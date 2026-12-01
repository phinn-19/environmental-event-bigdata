"""Offline tests: no real Gemini/Groq API calls and no API keys required."""

import json
import logging
import os
import types as pytypes
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

from google.genai import _api_client, types as genai_types

from src.dashboard.services.llm_service import (
    GEMINI_MAX_OUTPUT_TOKENS,
    GEMINI_THINKING_BUDGET,
    LLMIncompleteResponseError,
    LLMProviderResponse,
    LLMServiceError,
    MAX_EVIDENCE_IDS,
    build_prompt,
    event_fingerprint,
    explain_event,
    extract_gemini_provider_response,
    extract_groq_provider_response,
    resolve_gemini_credentials,
    resolve_groq_api_key,
)

ROOT = Path(__file__).resolve().parents[1]


class HTTPProblem(Exception):
    def __init__(self, status_code):
        self.status_code = status_code


class GeminiProblem(Exception):
    def __init__(self, code):
        self.code = code


class TestLLMService(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixtures = json.loads(
            (ROOT / "fixtures/events/events_mock.json").read_text(encoding="utf-8")
        )

    def setUp(self):
        self.event = deepcopy(self.fixtures[0])
        self.calls = []

    def primary(self, key, model, prompt):
        self.calls.append("gemini")
        return LLMProviderResponse(
            text="### Tóm tắt sự kiện\nGemini: dữ liệu đã được diễn giải đầy đủ.",
            finish_reason="STOP",
            is_complete=True,
            prompt_tokens=110,
            thoughts_tokens=0,
            output_tokens=64,
            total_tokens=174,
        )

    def secondary(self, key, model, prompt):
        self.calls.append("groq")
        return LLMProviderResponse(
            text="### Tóm tắt sự kiện\nGroq: dữ liệu đã được diễn giải đầy đủ.",
            finish_reason="stop",
            is_complete=True,
            prompt_tokens=110,
            output_tokens=58,
            total_tokens=168,
        )

    def explain(self, **overrides):
        kwargs = {
            "gemini_api_key": "dummy-gemini-key",
            "groq_api_key": "dummy-groq-key",
            "gemini_call": self.primary,
            "groq_call": self.secondary,
        }
        kwargs.update(overrides)
        return explain_event(self.event, **kwargs)

    def test_gemini_primary_success(self):
        result = self.explain()
        self.assertEqual(self.calls, ["gemini"])
        self.assertEqual(result.provider, "Gemini")
        self.assertFalse(result.used_fallback)
        self.assertTrue(result.is_complete)
        self.assertEqual(result.finish_reason, "STOP")
        self.assertEqual(result.output_tokens, 64)

    def test_fallback_on_gemini_429(self):
        def rate_limited(*_):
            self.calls.append("gemini")
            raise GeminiProblem(429)
        result = self.explain(gemini_call=rate_limited)
        self.assertEqual(self.calls, ["gemini", "groq"])
        self.assertEqual(result.provider, "Groq")
        self.assertTrue(result.used_fallback)
        self.assertTrue(result.is_complete)
        self.assertEqual(result.finish_reason, "stop")

    def test_fallback_on_503(self):
        def unavailable(*_):
            raise HTTPProblem(503)
        result = self.explain(gemini_call=unavailable)
        self.assertTrue(result.used_fallback)
        self.assertTrue(result.is_complete)

    def test_no_fallback_on_invalid_key_401(self):
        def invalid(*_):
            raise GeminiProblem(401)
        with self.assertRaises(LLMServiceError):
            self.explain(gemini_call=invalid)
        self.assertEqual(self.calls, [])

    def test_no_fallback_on_403(self):
        def invalid(*_):
            raise GeminiProblem(403)
        with self.assertRaises(LLMServiceError):
            self.explain(gemini_call=invalid)
        self.assertEqual(self.calls, [])

    def test_no_fallback_when_disabled(self):
        def limited(*_):
            self.calls.append("gemini")
            raise HTTPProblem(429)
        with self.assertRaises(LLMServiceError):
            self.explain(gemini_call=limited, allow_fallback=False)
        self.assertEqual(self.calls, ["gemini"])

    def test_no_fallback_when_key_missing(self):
        def limited(*_):
            raise HTTPProblem(429)
        with self.assertRaises(LLMServiceError):
            self.explain(gemini_call=limited, groq_api_key="")

    def test_fallback_failure_is_explicit(self):
        def limited(*_):
            raise HTTPProblem(429)
        def also_limited(*_):
            raise HTTPProblem(429)
        with self.assertRaisesRegex(LLMServiceError, "Cả Gemini và Groq"):
            self.explain(gemini_call=limited, groq_call=also_limited)

    def test_no_primary_key(self):
        with self.assertRaisesRegex(LLMServiceError, "GEMINI_API_KEY"):
            self.explain(gemini_api_key="")

    def test_no_fallback_when_primary_empty(self):
        def empty(*_):
            self.calls.append("gemini")
            return LLMProviderResponse(text="", finish_reason="STOP", is_complete=False)
        with self.assertRaises(LLMIncompleteResponseError):
            self.explain(gemini_call=empty)
        self.assertEqual(self.calls, ["gemini"])

    def test_raw_str_return_cannot_bypass_validation(self):
        def raw_str_mock(*_):
            self.calls.append("gemini")
            return "unvalidated raw text"
        with self.assertRaises(LLMIncompleteResponseError):
            self.explain(gemini_call=raw_str_mock)
        self.assertEqual(self.calls, ["gemini"])

    def test_gemini_max_tokens_partial_text_rejected_no_fallback(self):
        def truncated(*_):
            self.calls.append("gemini")
            return LLMProviderResponse(
                text="### Tóm tắt sự kiện\nNồng độ PM2.5 tăng vào lúc",
                finish_reason="MAX_TOKENS",
                is_complete=False,
                prompt_tokens=120,
                thoughts_tokens=700,
                output_tokens=200,
                total_tokens=1020,
            )
        with self.assertRaises(LLMIncompleteResponseError) as ctx:
            self.explain(gemini_call=truncated)
        self.assertEqual(ctx.exception.finish_reason, "MAX_TOKENS")
        self.assertEqual(ctx.exception.usage["output_tokens"], 200)
        self.assertEqual(self.calls, ["gemini"])

    def test_gemini_safety_and_block_reason_rejected_no_fallback(self):
        for reason in ("SAFETY", "PROHIBITED_CONTENT", "RECITATION"):
            with self.subTest(reason=reason):
                self.calls.clear()
                def blocked(*_, _r=reason):
                    self.calls.append("gemini")
                    return LLMProviderResponse(text="partial", finish_reason=_r, is_complete=False)
                with self.assertRaisesRegex(LLMServiceError, reason):
                    self.explain(gemini_call=blocked)
                self.assertEqual(self.calls, ["gemini"])

        def prompt_blocked(*_):
            return LLMProviderResponse(
                text="", finish_reason=None, is_complete=False, block_reason="SAFETY"
            )
        with self.assertRaisesRegex(LLMServiceError, "SAFETY"):
            self.explain(gemini_call=prompt_blocked)

    def test_gemini_thinking_only_empty_visible_text_rejected(self):
        fake_answer = pytypes.SimpleNamespace(
            prompt_feedback=None,
            usage_metadata=pytypes.SimpleNamespace(
                prompt_token_count=100, thoughts_token_count=880,
                candidates_token_count=0, total_token_count=980,
            ),
            candidates=[
                pytypes.SimpleNamespace(
                    finish_reason=genai_types.FinishReason.STOP,
                    content=pytypes.SimpleNamespace(
                        parts=[pytypes.SimpleNamespace(text="internal reasoning", thought=True)]
                    ),
                )
            ],
        )
        extracted = extract_gemini_provider_response(fake_answer)
        self.assertFalse(extracted.is_complete)
        self.assertEqual(extracted.text, "")
        self.assertEqual(extracted.thoughts_tokens, 880)
        with self.assertRaisesRegex(LLMIncompleteResponseError, "thoughts_tokens=880"):
            self.explain(gemini_call=lambda *_: extracted)

    def test_gemini_malformed_or_missing_metadata_rejected(self):
        # Empty candidates list
        extracted_empty = extract_gemini_provider_response(pytypes.SimpleNamespace(candidates=[]))
        self.assertFalse(extracted_empty.is_complete)
        with self.assertRaises(LLMIncompleteResponseError):
            self.explain(gemini_call=lambda *_: extracted_empty)

        # Missing finish_reason (None) with text present must NOT be treated as complete
        missing_fr = extract_gemini_provider_response(
            pytypes.SimpleNamespace(
                candidates=[
                    pytypes.SimpleNamespace(
                        finish_reason=None,
                        content=pytypes.SimpleNamespace(
                            parts=[pytypes.SimpleNamespace(text="partial text", thought=False)]
                        ),
                    )
                ]
            )
        )
        self.assertFalse(missing_fr.is_complete)
        with self.assertRaisesRegex(LLMIncompleteResponseError, "finish_reason=None"):
            self.explain(gemini_call=lambda *_: missing_fr)

    def test_groq_length_and_content_filter_rejected(self):
        def transient_gemini(*_):
            raise HTTPProblem(429)

        truncated_groq = extract_groq_provider_response(
            pytypes.SimpleNamespace(
                choices=[
                    pytypes.SimpleNamespace(
                        finish_reason="length",
                        message=pytypes.SimpleNamespace(content="cắt giữa câu"),
                    )
                ],
                usage=pytypes.SimpleNamespace(prompt_tokens=90, completion_tokens=1200, total_tokens=1290),
            )
        )
        self.assertFalse(truncated_groq.is_complete)
        with self.assertRaises(LLMIncompleteResponseError):
            self.explain(gemini_call=transient_gemini, groq_call=lambda *_: truncated_groq)

        blocked_groq = extract_groq_provider_response(
            pytypes.SimpleNamespace(
                choices=[
                    pytypes.SimpleNamespace(
                        finish_reason="content_filter",
                        message=pytypes.SimpleNamespace(content=""),
                    )
                ]
            )
        )
        with self.assertRaisesRegex(LLMServiceError, "content_filter"):
            self.explain(gemini_call=transient_gemini, groq_call=lambda *_: blocked_groq)

    def test_gemini_sdk_config_and_scoped_dual_key_warning_suppression(self):
        captured_configs = []
        captured_warnings = []

        class CaptureHandler(logging.Handler):
            def emit(self, record):
                captured_warnings.append(record.getMessage())

        class FakeModels:
            def generate_content(self, *, model, contents, config):
                captured_configs.append((model, config))
                return pytypes.SimpleNamespace(
                    prompt_feedback=None,
                    usage_metadata=pytypes.SimpleNamespace(
                        prompt_token_count=100, thoughts_token_count=0,
                        candidates_token_count=150, total_token_count=250,
                    ),
                    candidates=[
                        pytypes.SimpleNamespace(
                            finish_reason=genai_types.FinishReason.STOP,
                            content=pytypes.SimpleNamespace(
                                parts=[pytypes.SimpleNamespace(text="Hoàn chỉnh.", thought=False)]
                            ),
                        )
                    ],
                )

        from google import genai
        real_client_cls = genai.Client

        def wrapped_client(*, api_key=None, http_options=None):
            # Trigger BaseApiClient dual-key logger check inside _gemini_request's scoped filter
            real_instance = real_client_cls(api_key=api_key, http_options=http_options)
            real_instance.close()
            return pytypes.SimpleNamespace(models=FakeModels(), close=lambda: None)

        handler = CaptureHandler()
        _api_client.logger.addHandler(handler)
        try:
            with patch.dict(
                os.environ,
                {"GOOGLE_API_KEY": "dummy-google-001", "GEMINI_API_KEY": "dummy-gemini-001"},
                clear=False,
            ), patch("google.genai.Client", side_effect=wrapped_client):
                res = explain_event(self.event)
        finally:
            _api_client.logger.removeHandler(handler)

        self.assertTrue(res.is_complete)
        self.assertEqual(len(captured_configs), 1)
        _, cfg = captured_configs[0]
        self.assertEqual(cfg.max_output_tokens, GEMINI_MAX_OUTPUT_TOKENS)
        self.assertEqual(cfg.thinking_config.thinking_budget, GEMINI_THINKING_BUDGET)
        self.assertFalse(any("Both GOOGLE_API_KEY and GEMINI_API_KEY" in w for w in captured_warnings))

    def test_credential_resolution_precedence_with_dummy_values(self):
        # GEMINI_API_KEY takes precedence over GOOGLE_API_KEY and flags conflict
        env_both = {"GEMINI_API_KEY": "dummy-gem-1", "GOOGLE_API_KEY": "dummy-goog-1"}
        key, src, dual = resolve_gemini_credentials(env_getter=lambda k, d="": env_both.get(k, d))
        self.assertEqual(key, "dummy-gem-1")
        self.assertEqual(src, "GEMINI_API_KEY")
        self.assertTrue(dual)

        # Fallback cleanly to GOOGLE_API_KEY when GEMINI_API_KEY is unset
        env_google_only = {"GOOGLE_API_KEY": "dummy-goog-only"}
        key2, src2, dual2 = resolve_gemini_credentials(env_getter=lambda k, d="": env_google_only.get(k, d))
        self.assertEqual(key2, "dummy-goog-only")
        self.assertEqual(src2, "GOOGLE_API_KEY")
        self.assertFalse(dual2)

        # Groq resolution from secret fallback
        groq_k = resolve_groq_api_key(
            env_getter=lambda k, d="": "",
            secret_getter=lambda k: "dummy-groq-secret" if k == "GROQ_API_KEY" else "",
        )
        self.assertEqual(groq_k, "dummy-groq-secret")

    def test_weather_null_is_preserved(self):
        prompt = build_prompt(self.event)
        self.assertIn('"weather_context": null', prompt)
        self.assertIn('"source": "OpenAQ"', prompt)

    def test_fire_metrics_are_preserved(self):
        prompt = build_prompt(deepcopy(self.fixtures[1]))
        self.assertIn('"hotspot_count": 2', prompt)
        self.assertIn('"source": "NASA FIRMS"', prompt)

    def test_evidence_ids_are_bounded(self):
        self.event["evidence_ids"] = [f"e-{i}" for i in range(40)]
        prompt = build_prompt(self.event)
        self.assertIn('"evidence_count": 40', prompt)
        self.assertIn(f'"e-{MAX_EVIDENCE_IDS-1}"', prompt)
        self.assertNotIn(f'"e-{MAX_EVIDENCE_IDS}"', prompt)

    def test_invalid_event_rejected_before_any_network(self):
        self.event.pop("event_type")
        with self.assertRaises(Exception):
            self.explain()
        self.assertEqual(self.calls, [])

    def test_changed_event_changes_fingerprint(self):
        before = event_fingerprint(self.event)
        self.event["metrics"]["peak_ugm3"] = 95
        self.assertNotEqual(before, event_fingerprint(self.event))


if __name__ == "__main__":
    unittest.main(verbosity=2)
