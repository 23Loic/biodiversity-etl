"""
Client HTTP asynchrone robuste avec:
- Rate limiting (token bucket via aiolimiter)
- Retries exponentiels (tenacity)
- Gestion intelligente des erreurs
- Sessions avec pooling
"""

import asyncio
import logging
from typing import Any
from dataclasses import dataclass
from enum import Enum

import aiohttp
from aiolimiter import AsyncLimiter
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
    before_sleep_log
)

from config import settings

logger = logging.getLogger(__name__)


class APIError(Exception):
    """Erreur API de base"""
    pass


class PermanentAPIError(APIError):
    """Erreur permanente (404, 400) - ne pas réessayer"""
    def __init__(self, message: str, status_code: int):
        super().__init__(message)
        self.status_code = status_code


class TransientAPIError(APIError):
    """Erreur temporaire (5xx, 429) - réessayer"""
    def __init__(self, message: str, status_code: int):
        super().__init__(message)
        self.status_code = status_code


class RateLimitError(TransientAPIError):
    """Erreur 429 - rate limit atteint"""
    pass


@dataclass
class APIResponse:
    """Réponse API normalisée"""
    success: bool
    data: Any | None
    error: str | None = None
    status_code: int | None = None


class RobustHTTPClient:
    """
    Client HTTP avec rate limiting et retries intégrés.
    Un client par API (GBIF, Wikipedia) avec ses propres limites.
    """
    
    def __init__(
        self,
        name: str,
        requests_per_second: float,
        concurrent_limit: int,
        timeout_seconds: int,
        user_agent: str,
        base_headers: dict | None = None
    ):
        self.name = name
        self.timeout = aiohttp.ClientTimeout(total=timeout_seconds)
        self.user_agent = user_agent
        self.base_headers = base_headers or {}
        
        # Rate limiter (token bucket)
        self.rate_limiter = AsyncLimiter(
            max_rate=requests_per_second,
            time_period=1.0
        )
        
        # Semaphore pour limiter la concurrence
        self.semaphore = asyncio.Semaphore(concurrent_limit)
        
        # Session (créée à l'initialisation async)
        self._session: aiohttp.ClientSession | None = None
        
        # Stats
        self.stats = {
            "total_requests": 0,
            "successful": 0,
            "failed_permanent": 0,
            "failed_retry": 0,
            "rate_limited": 0
        }
    
    async def __aenter__(self):
        """Crée la session HTTP"""
        connector = aiohttp.TCPConnector(
            limit=100,  # Pool de connexions
            limit_per_host=30,
            ttl_dns_cache=300,
            enable_cleanup_closed=True
        )
        
        headers = {
            "User-Agent": self.user_agent,
            **self.base_headers
        }
        
        self._session = aiohttp.ClientSession(
            connector=connector,
            timeout=self.timeout,
            headers=headers
        )
        logger.info(f"Client HTTP '{self.name}' initialisé")
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Ferme proprement la session"""
        if self._session:
            await self._session.close()
            # Attendre que le connector se ferme
            await asyncio.sleep(0.25)
        logger.info(f"Client HTTP '{self.name}' fermé - Stats: {self.stats}")
    
    def _classify_error(self, status: int, message: str) -> APIError:
        """Classifie une erreur HTTP"""
        if status == 429:
            self.stats["rate_limited"] += 1
            return RateLimitError(f"Rate limit: {message}", status)
        elif status in settings.retry.permanent_failure_codes:
            return PermanentAPIError(f"Erreur permanente: {message}", status)
        elif status in settings.retry.retry_status_codes:
            return TransientAPIError(f"Erreur temporaire: {message}", status)
        else:
            # Par défaut, erreur inconnue = réessayer
            return TransientAPIError(f"Erreur HTTP {status}: {message}", status)
    
    async def _do_request(
        self,
        method: str,
        url: str,
        **kwargs
    ) -> aiohttp.ClientResponse:
        """Exécute une requête avec rate limiting et semaphore"""
        async with self.semaphore:
            await self.rate_limiter.acquire()
            self.stats["total_requests"] += 1
            
            if not self._session:
                raise RuntimeError("Client non initialisé - utiliser 'async with'")
            
            response = await self._session.request(method, url, **kwargs)
            return response
    
    @retry(
        retry=retry_if_exception_type(TransientAPIError),
        stop=stop_after_attempt(settings.retry.max_retries),
        wait=wait_exponential(
            multiplier=settings.retry.base_delay_seconds,
            max=settings.retry.max_delay_seconds,
            exp_base=settings.retry.exponential_base
        ),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True
    )
    async def get_json(
        self,
        url: str,
        params: dict | None = None,
        headers: dict | None = None
    ) -> APIResponse:
        """
        GET avec parsing JSON.
        Retries automatiques sur erreurs temporaires.
        """
        try:
            response = await self._do_request(
                "GET",
                url,
                params=params,
                headers=headers
            )
            
            if response.status == 200:
                self.stats["successful"] += 1
                data = await response.json()
                return APIResponse(success=True, data=data, status_code=200)
            else:
                text = await response.text()
                error = self._classify_error(response.status, text[:200])
                raise error
                
        except aiohttp.ClientError as e:
            # Erreurs réseau = réessayer
            raise TransientAPIError(f"Erreur réseau: {str(e)}", 0)
    
    @retry(
        retry=retry_if_exception_type(TransientAPIError),
        stop=stop_after_attempt(settings.retry.max_retries),
        wait=wait_exponential(
            multiplier=settings.retry.base_delay_seconds,
            max=settings.retry.max_delay_seconds,
            exp_base=settings.retry.exponential_base
        ),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True
    )
    async def get_text(
        self,
        url: str,
        params: dict | None = None,
        headers: dict | None = None
    ) -> APIResponse:
        """GET avec réponse texte (pour HTML)"""
        try:
            response = await self._do_request(
                "GET",
                url,
                params=params,
                headers=headers
            )
            
            if response.status == 200:
                self.stats["successful"] += 1
                text = await response.text()
                return APIResponse(success=True, data=text, status_code=200)
            else:
                text = await response.text()
                error = self._classify_error(response.status, text[:200])
                raise error
                
        except aiohttp.ClientError as e:
            raise TransientAPIError(f"Erreur réseau: {str(e)}", 0)
    
    async def safe_get_json(
        self,
        url: str,
        params: dict | None = None
    ) -> APIResponse:
        """
        Version safe qui capture les exceptions et retourne APIResponse.
        Utile pour les appels en batch où on veut continuer malgré les erreurs.
        """
        try:
            return await self.get_json(url, params)
        except PermanentAPIError as e:
            self.stats["failed_permanent"] += 1
            return APIResponse(
                success=False,
                data=None,
                error=str(e),
                status_code=e.status_code
            )
        except TransientAPIError as e:
            self.stats["failed_retry"] += 1
            return APIResponse(
                success=False,
                data=None,
                error=f"Échec après {settings.retry.max_retries} tentatives: {e}",
                status_code=e.status_code
            )
        except Exception as e:
            self.stats["failed_retry"] += 1
            return APIResponse(
                success=False,
                data=None,
                error=f"Erreur inattendue: {str(e)}"
            )


def create_gbif_client() -> RobustHTTPClient:
    """Factory pour client GBIF"""
    return RobustHTTPClient(
        name="GBIF",
        requests_per_second=settings.rate_limits.gbif_requests_per_second,
        concurrent_limit=settings.rate_limits.gbif_concurrent_requests,
        timeout_seconds=settings.rate_limits.gbif_timeout_seconds,
        user_agent=settings.wikipedia.user_agent  # Même user-agent partout
    )


def create_wikipedia_client() -> RobustHTTPClient:
    """Factory pour client Wikipedia - PLUS RESTRICTIF"""
    return RobustHTTPClient(
        name="Wikipedia",
        requests_per_second=settings.rate_limits.wiki_requests_per_second,
        concurrent_limit=settings.rate_limits.wiki_concurrent_requests,
        timeout_seconds=settings.rate_limits.wiki_timeout_seconds,
        user_agent=settings.wikipedia.user_agent,
        base_headers={
            "Accept": "application/json",
            "Accept-Encoding": "gzip"
        }
    )
