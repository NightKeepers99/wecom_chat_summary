"""基于 OpenAI 兼容接口 + Pydantic v2 的受控结构化 LLM 客户端。"""

import json
import os
import time
from dataclasses import dataclass
from typing import Any, Dict, Generic, Optional, Type, TypeVar

from pydantic import BaseModel, ValidationError


T = TypeVar("T", bound=BaseModel)


@dataclass(frozen=True)
class StructuredLlmResult(Generic[T]):
    parsed: T
    retries: int
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    elapsed_ms: int


def create_openai_client_from_env():
    """复用项目现有 QWEN_* / LLM_* 环境变量初始化 OpenAI 兼容客户端。"""
    from openai import OpenAI

    api_key = (
        os.environ.get("QWEN_API_KEY") or os.environ.get("LLM_API_KEY") or ""
    ).strip()
    base_url = (
        os.environ.get("QWEN_BASE_URL")
        or os.environ.get("LLM_BASE_URL")
        or "https://maas.qianwenaiapi.com/compatible-mode/v1"
    ).strip()
    if not api_key:
        raise ValueError("Missing required QWEN_API_KEY or LLM_API_KEY environment variable")
    return OpenAI(api_key=api_key, base_url=base_url)


def default_llm_model() -> str:
    return (
        os.environ.get("QWEN_MODEL")
        or os.environ.get("LLM_MODEL")
        or "qwen3.7-plus"
    ).strip() or "qwen3.7-plus"


def default_llm_temperature() -> Optional[float]:
    raw = os.environ.get("LLM_TEMPERATURE", "0.0").strip()
    return float(raw) if raw else 0.0


def default_llm_enable_thinking() -> Optional[bool]:
    raw = os.environ.get("LLM_ENABLE_THINKING", "").strip().lower()
    if raw in {"1", "true", "yes"}:
        return True
    if raw in {"0", "false", "no"}:
        return False
    return None


class StructuredLlmClient:
    """使用 json_object 模式 + Pydantic model_validate_json 强校验 + 失败自动重试。"""

    def __init__(
        self,
        client,
        model: str = "qwen3.7-plus",
        temperature: Optional[float] = 0.0,
        enable_thinking: Optional[bool] = None,
    ):
        self.client = client
        self.model = model
        self.temperature = temperature
        self.enable_thinking = enable_thinking

    def complete_structured(
        self,
        system_prompt: str,
        user_payload: Dict[str, Any],
        response_model: Type[T],
        max_retries: int = 1,
    ) -> StructuredLlmResult[T]:
        schema_json = json.dumps(
            response_model.model_json_schema(), ensure_ascii=False
        )
        full_system_prompt = (
            f"{system_prompt}\n\n"
            "你必须严格输出单个合法 JSON 对象，不得包含 Markdown 代码块或任何额外解释文字，"
            "且必须严格符合以下 JSON Schema（禁止输出 Schema 未定义的字段）：\n"
            f"{schema_json}"
        )
        messages = [
            {"role": "system", "content": full_system_prompt},
            {"role": "user", "content": json.dumps(user_payload, ensure_ascii=False)},
        ]

        prompt_tokens = 0
        completion_tokens = 0
        total_tokens = 0
        start_time = time.perf_counter()

        last_error: Optional[Exception] = None
        for attempt in range(max_retries + 1):
            kwargs: Dict[str, Any] = {
                "model": self.model,
                "messages": messages,
                "response_format": {"type": "json_object"},
            }
            if self.temperature is not None:
                kwargs["temperature"] = self.temperature
            if self.enable_thinking is not None:
                kwargs["extra_body"] = {"enable_thinking": self.enable_thinking}

            response = self.client.chat.completions.create(**kwargs)
            usage = getattr(response, "usage", None)
            if usage is not None:
                prompt_tokens += int(getattr(usage, "prompt_tokens", 0) or 0)
                completion_tokens += int(getattr(usage, "completion_tokens", 0) or 0)
                total_tokens += int(getattr(usage, "total_tokens", 0) or 0)

            raw_content = (response.choices[0].message.content or "").strip()
            try:
                parsed = response_model.model_validate_json(raw_content)
                elapsed_ms = int((time.perf_counter() - start_time) * 1000)
                return StructuredLlmResult(
                    parsed=parsed,
                    retries=attempt,
                    prompt_tokens=prompt_tokens,
                    completion_tokens=completion_tokens,
                    total_tokens=total_tokens,
                    elapsed_ms=elapsed_ms,
                )
            except (ValidationError, ValueError) as exc:
                last_error = exc
                if attempt >= max_retries:
                    break
                messages = list(messages) + [
                    {"role": "assistant", "content": raw_content or "{}"},
                    {
                        "role": "user",
                        "content": (
                            f"上一次输出未通过 Schema 校验（ValidationError）：{exc}\n"
                            "请严格按 Schema 修正并仅输出合法 JSON 对象。"
                        ),
                    },
                ]

        raise ValueError(
            f"LLM output failed schema validation after {max_retries + 1} attempts: {last_error}"
        ) from last_error
