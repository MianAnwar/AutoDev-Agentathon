import json
import time
from typing import Any

import httpx
from pydantic import BaseModel, ValidationError

from app.config import get_settings


class LLMError(RuntimeError):
    pass


class LiteLLMClient:
    """Small OpenAI-compatible client for a LiteLLM gateway; never logs prompts or keys."""

    async def complete_json(
        self,
        *,
        model: str,
        system: str,
        user: str,
        response_model: type[BaseModel],
        max_tokens: int = 5000,
    ) -> tuple[BaseModel, dict[str, Any]]:
        settings = get_settings()
        if not settings.litellm_api_key:
            raise LLMError("LiteLLM is not configured: set LITELLM_API_KEY")
        endpoint = settings.litellm_base_url.rstrip("/") + "/chat/completions"
        headers = {"Authorization": f"Bearer {settings.litellm_api_key.get_secret_value()}"}
        payload = {
            "model": model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "response_format": {"type": "json_object"},
            "temperature": 0.1,
            "max_tokens": max_tokens,
        }
        started = time.perf_counter()
        try:
            async with httpx.AsyncClient(timeout=settings.litellm_timeout_seconds) as client:
                response = await client.post(endpoint, headers=headers, json=payload)
                response.raise_for_status()
            body = response.json()
            raw = body["choices"][0]["message"]["content"]
            if isinstance(raw, list):
                raw = "".join(part.get("text", "") for part in raw if isinstance(part, dict))
            parsed = response_model.model_validate(json.loads(raw))
        except (httpx.HTTPError, KeyError, IndexError, TypeError, json.JSONDecodeError) as exc:
            raise LLMError(f"LiteLLM request or JSON response failed: {type(exc).__name__}") from exc
        except ValidationError as exc:
            raise LLMError(f"Agent returned a response that did not match its schema: {exc}") from exc

        usage = body.get("usage") or {}
        cost = usage.get("cost") or response.headers.get("x-litellm-response-cost")
        metrics = {
            "model": body.get("model", model),
            "request_id": body.get("id"),
            "latency_ms": round((time.perf_counter() - started) * 1000),
            "prompt_tokens": usage.get("prompt_tokens", 0),
            "completion_tokens": usage.get("completion_tokens", 0),
            "total_tokens": usage.get("total_tokens", 0),
        }
        if cost is not None:
            try:
                metrics["cost_usd"] = round(float(cost), 8)
            except (TypeError, ValueError):
                pass
        return parsed, metrics


litellm = LiteLLMClient()
