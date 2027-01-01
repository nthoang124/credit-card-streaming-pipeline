"""Cảnh báo thời gian thực (fail-open) qua Zalo Bot hoặc Webhook (Discord/Slack).

Thiết kế an toàn vận hành:
- Tắt mặc định khi không cấu hình `ZALO_BOT_TOKEN`+`ZALO_CHAT_ID` hoặc `ALERT_WEBHOOK_URL`.
- Chỉ dùng thư viện chuẩn (`urllib.request`), không thêm dependency vào image Spark/Airflow.
- Mọi lỗi mạng/timeout đều được bắt và ghi log cảnh báo, tuyệt đối không làm dừng pipeline.
"""

from __future__ import annotations

import json
import logging
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from decimal import Decimal, InvalidOperation
from typing import Any

from common.config import Settings, settings

logger = logging.getLogger("common.alerts")

_DISCORD_COLORS = {
    "CRITICAL": 0xDC2626,  # Đỏ đậm (Circuit Breaker / Fraud)
    "FRAUD": 0xDC2626,
    "WARNING": 0xD97706,   # Cam vàng
    "INFO": 0x0F766E,      # Xanh ngọc
}


_SEVERITY_ICONS = {
    "CRITICAL": "🛑",
    "FRAUD": "🚨",
    "WARNING": "⚠️",
    "INFO": "ℹ️",
}
_ZALO_MAX_TEXT_LEN = 2000


def is_alerting_enabled(cfg: Settings = settings) -> bool:
    """Trả về True nếu đã cấu hình ít nhất một kênh cảnh báo (Zalo Bot / Webhook)."""
    has_zalo = bool(
        cfg.zalo_bot_token
        and cfg.zalo_bot_token.strip()
        and cfg.zalo_chat_id
        and cfg.zalo_chat_id.strip()
    )
    has_webhook = bool(cfg.alert_webhook_url and cfg.alert_webhook_url.strip())
    return has_zalo or has_webhook


def _is_discord_url(url: str) -> bool:
    lower = url.lower()
    return "discord.com/api/webhooks/" in lower or "discordapp.com/api/webhooks/" in lower


def _build_webhook_payload(
    url: str,
    title: str,
    body: str,
    *,
    severity: str,
    fields: Mapping[str, str] | None,
) -> dict[str, Any]:
    sev = severity.upper()
    if _is_discord_url(url):
        embed: dict[str, Any] = {
            "title": f"[{sev}] {title}",
            "description": body,
            "color": _DISCORD_COLORS.get(sev, 0x0F766E),
        }
        if fields:
            embed["fields"] = [
                {"name": str(k), "value": str(v), "inline": True}
                for k, v in fields.items()
            ]
        return {"username": "Credit Card Pipeline Guard", "embeds": [embed]}

    # Slack / generic JSON webhook
    lines = [f"*[{sev}] {title}*", body]
    if fields:
        lines.extend(f"- {k}: {v}" for k, v in fields.items())
    return {
        "text": "\n".join(lines),
        "severity": sev,
        "title": title,
        "body": body,
        "fields": dict(fields) if fields else {},
    }


def _build_zalo_payload(
    chat_id: str,
    title: str,
    body: str,
    *,
    severity: str,
    fields: Mapping[str, str] | None,
) -> dict[str, Any]:
    sev = severity.upper()
    icon = _SEVERITY_ICONS.get(sev, "🔔")
    sections = [f"{icon} [{sev}] {title}", body]
    if fields:
        sections.append("\n".join(f"• {k}: {v}" for k, v in fields.items()))
    text = "\n\n".join(sections)
    if len(text) > _ZALO_MAX_TEXT_LEN:
        text = text[: _ZALO_MAX_TEXT_LEN - 1] + "…"
    return {"chat_id": chat_id, "text": text}


def _default_urlopen(req: urllib.request.Request, timeout: float) -> Any:
    return urllib.request.urlopen(req, timeout=timeout)


def _post_json(
    url: str,
    payload: dict[str, Any],
    *,
    timeout_s: float,
    urlopen_fn: Callable[..., Any] | None,
) -> bytes:
    opener = urlopen_fn or _default_urlopen
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={
            "Content-Type": "application/json; charset=utf-8",
            "User-Agent": "credit-card-streaming-pipeline/1.0",
        },
        method="POST",
    )
    with opener(req, timeout=timeout_s) as resp:
        return resp.read()


def fetch_zalo_chat_id(
    bot_token: str,
    *,
    timeout_s: int = 20,
    api_base: str | None = None,
    urlopen_fn: Callable[..., Any] | None = None,
) -> dict[str, Any] | None:
    """Gọi Zalo Bot `getUpdates` (long polling) để lấy `chat_id` sau khi nhắn cho bot."""
    base = (api_base or settings.zalo_bot_api_base).rstrip("/")
    url = f"{base}/bot{bot_token.strip()}/getUpdates"
    raw = _post_json(
        url,
        {"timeout": int(timeout_s)},
        timeout_s=float(timeout_s) + 5.0,
        urlopen_fn=urlopen_fn,
    )
    parsed = json.loads(raw.decode("utf-8"))
    if not parsed.get("ok"):
        raise RuntimeError(f"Zalo getUpdates trả lỗi: {parsed}")
    result = parsed.get("result")
    if not result:
        return None
    # Hỗ trợ cả object đơn lẻ (Zalo Bot v1) hoặc danh sách sự kiện
    event = result[-1] if isinstance(result, list) else result
    msg = event.get("message") if isinstance(event, dict) else None
    if not isinstance(msg, dict):
        return None
    chat = msg.get("chat") or {}
    sender = msg.get("from") or {}
    chat_id = chat.get("id") or sender.get("id")
    if not chat_id:
        return None
    return {
        "chat_id": str(chat_id),
        "chat_type": str(chat.get("chat_type") or "PRIVATE"),
        "display_name": str(sender.get("display_name") or ""),
        "text": str(msg.get("text") or ""),
    }


def send_alert(
    title: str,
    body: str,
    *,
    severity: str = "WARNING",
    fields: Mapping[str, str] | None = None,
    cfg: Settings = settings,
    urlopen_fn: Callable[..., Any] | None = None,
) -> bool:
    """Gửi cảnh báo tới các kênh đã bật; luôn fail-open (trả True nếu gửi được ≥ 1 kênh)."""
    if not is_alerting_enabled(cfg):
        return False

    sent_any = False
    if (
        cfg.zalo_bot_token
        and cfg.zalo_bot_token.strip()
        and cfg.zalo_chat_id
        and cfg.zalo_chat_id.strip()
    ):
        base = cfg.zalo_bot_api_base.rstrip("/")
        zalo_url = f"{base}/bot{cfg.zalo_bot_token.strip()}/sendMessage"
        zalo_payload = _build_zalo_payload(
            cfg.zalo_chat_id.strip(),
            title,
            body,
            severity=severity,
            fields=fields,
        )
        try:
            raw = _post_json(
                zalo_url,
                zalo_payload,
                timeout_s=cfg.alert_timeout_s,
                urlopen_fn=urlopen_fn,
            )
            resp_json = json.loads(raw.decode("utf-8")) if raw else {"ok": True}
            if isinstance(resp_json, dict) and resp_json.get("ok") is False:
                logger.warning("Zalo Bot API từ chối gửi cảnh báo (%s): %s", title, resp_json)
            else:
                sent_any = True
        except Exception as exc:  # pragma: no cover - bảo vệ fail-open
            logger.warning("Không gửi được cảnh báo Zalo Bot (%s): %s", title, exc)
    if cfg.alert_webhook_url and cfg.alert_webhook_url.strip():
        webhook_url = cfg.alert_webhook_url.strip()
        payload = _build_webhook_payload(
            webhook_url, title, body, severity=severity, fields=fields
        )
        try:
            _post_json(
                webhook_url,
                payload,
                timeout_s=cfg.alert_timeout_s,
                urlopen_fn=urlopen_fn,
            )
            sent_any = True
        except Exception as exc:  # pragma: no cover - bảo vệ fail-open
            logger.warning("Không gửi được cảnh báo Webhook (%s): %s", title, exc)

    return sent_any


def _parse_usd(raw: Any) -> Decimal:
    if raw is None:
        return Decimal("0")
    try:
        return Decimal(str(raw).strip())
    except (InvalidOperation, ValueError):
        return Decimal("0")


def notify_fraud_batch(
    fraud_records: Sequence[Mapping[str, Any]],
    *,
    batch_id: int,
    total_count: int | None = None,
    cfg: Settings = settings,
    urlopen_fn: Callable[..., Any] | None = None,
) -> bool:
    """Gửi cảnh báo gian lận tức thì cho một micro-batch Spark (gộp gọn để tránh spam)."""
    if not fraud_records or not is_alerting_enabled(cfg):
        return False

    count = total_count if total_count is not None else len(fraud_records)
    if count == 1:
        rec = fraud_records[0]
        user_card = f"user={rec.get('user_id', '?')} / card={rec.get('card_id', '?')}"
        channel = str(rec.get("use_chip") or "UNKNOWN")
        tx_time = f"{rec.get('transaction_date', '')} {rec.get('transaction_time', '')}".strip()
        fields = {
            "Thẻ bị ảnh hưởng": user_card,
            "Số tiền (USD)": f"{rec.get('amount_usd', '?')} USD",
            "Kênh giao dịch": channel,
            "Đơn vị (Merchant)": str(rec.get("merchant_name") or "?"),
            "Thời gian GD": tx_time or "N/A",
            "Run / Batch": f"{rec.get('run_id', '?')} (batch {batch_id})",
        }
        body = (
            "Spark Structured Streaming vừa tách 1 giao dịch gian lận sang nhánh audit/fraud.\n"
            "Khuyến nghị Câu 10: Tạm khóa thẻ ngay lập tức và kích hoạt xác thực OTP/3DS "
            "(gian lận trong dữ liệu thường bùng phát theo đợt liên tiếp trên cùng một thẻ)."
        )
        return send_alert(
            "Phát hiện giao dịch gian lận thời gian thực!",
            body,
            severity="FRAUD",
            fields=fields,
            cfg=cfg,
            urlopen_fn=urlopen_fn,
        )

    # Nhiều vụ trong cùng micro-batch (VD: nạp batch lớn) -> gộp 1 bản tin tóm tắt chống spam
    total_usd = sum((_parse_usd(r.get("amount_usd")) for r in fraud_records), Decimal("0"))
    cards = sorted({f"{r.get('user_id', '?')}/{r.get('card_id', '?')}" for r in fraud_records})
    online_cnt = sum(1 for r in fraud_records if "online" in str(r.get("use_chip", "")).lower())
    top_samples = sorted(
        fraud_records, key=lambda r: _parse_usd(r.get("amount_usd")), reverse=True
    )[:3]
    sample_lines = [
        f"• card={r.get('card_id', '?')} | {r.get('amount_usd', '?')} USD | "
        f"{r.get('use_chip', '?')} | "
        f"{r.get('transaction_date', '')} {r.get('transaction_time', '')}"
        for r in top_samples
    ]
    run_ids = sorted({str(r.get("run_id", "?")) for r in fraud_records})
    fields = {
        "Số vụ gian lận": str(count),
        "Tổng mẫu USD": f"{total_usd:.2f} USD",
        "Kênh trực tuyến": f"{online_cnt}/{len(fraud_records)} mẫu",
        "Thẻ liên quan": ", ".join(cards[:5]),
        "Run / Batch": f"{', '.join(run_ids[:2])} (batch {batch_id})",
    }
    body = (
        f"Phát hiện {count} giao dịch gian lận trong micro-batch #{batch_id}.\n"
        "Top giao dịch giá trị cao nhất:\n"
        + "\n".join(sample_lines)
        + "\nKhuyến nghị Câu 10: Tạm khóa ngay các thẻ liên quan để chặn chuỗi khai thác tiếp theo."
    )
    return send_alert(
        f"Cảnh báo đợt gian lận ({count} giao dịch)!",
        body,
        severity="FRAUD",
        fields=fields,
        cfg=cfg,
        urlopen_fn=urlopen_fn,
    )


def notify_reconciliation_blocked(
    audit_record: Mapping[str, Any],
    *,
    failed_invariants: Sequence[str],
    cfg: Settings = settings,
    urlopen_fn: Callable[..., Any] | None = None,
) -> bool:
    """Gửi cảnh báo đỏ khi Circuit Breaker (`reconcile_gate`) CHẶN công bố snapshot."""
    if not is_alerting_enabled(cfg):
        return False

    counts = audit_record.get("counts", {})
    sums = audit_record.get("sums", {})
    fields = {
        "Snapshot bị chặn": str(audit_record.get("snapshot_id", "?")),
        "Run ID": str(audit_record.get("run_id", "?")),
        "Bất biến lỗi": ", ".join(failed_invariants),
        "Thiếu / Thừa ID": (
            f"missing={counts.get('missing_in_hdfs', '?')} / "
            f"extra={counts.get('extra_in_hdfs', '?')}"
        ),
        "Tổng USD (Kafka vs HDFS)": (
            f"{sums.get('kafka_valid_amount_usd', '?')} vs "
            f"{sums.get('hdfs_valid_amount_usd', '?')}"
        ),
    }
    body = (
        "Cổng đối soát tự động (Circuit Breaker) đã CHẶN tác vụ publish để bảo vệ "
        "báo cáo Power BI khỏi dữ liệu lệch.\n"
        "Bản công bố trước đó trong /credit_card/reports/published vẫn được giữ nguyên an toàn."
    )
    return send_alert(
        "CIRCUIT BREAKER: Đã chặn công bố Snapshot do lệch đối soát!",
        body,
        severity="CRITICAL",
        fields=fields,
        cfg=cfg,
        urlopen_fn=urlopen_fn,
    )


def notify_fx_scraping_fallback(
    fx_record: Mapping[str, Any],
    *,
    api_error: str,
    cfg: Settings = settings,
    urlopen_fn: Callable[..., Any] | None = None,
) -> bool:
    """Gửi cảnh báo mức WARNING khi XML API Vietcombank lỗi và đã chuyển sang Web Scraping."""
    if not is_alerting_enabled(cfg):
        return False

    short_err = api_error.strip().splitlines()[0][:180] if api_error else "Không rõ nguyên nhân"
    fields = {
        "Ngày áp dụng (fx_date)": str(fx_record.get("fx_date", "?")),
        "Tỷ giá mua CK": f"{fx_record.get('rate', '?')} VND/USD",
        "Phương thức dự phòng": str(fx_record.get("retrieval_method", "scraping")),
        "Lỗi XML API gốc": short_err,
    }
    body = (
        "XML API tỷ giá Vietcombank không phản hồi sau các lần thử lại. "
        "Hệ thống đã tự động chuyển sang mô-đun Web Scraping và lưu bất biến lên HDFS "
        "để Spark Streaming quy đổi VND không bị gián đoạn."
    )
    return send_alert(
        "Tỷ giá Vietcombank chuyển sang Web Scraping dự phòng",
        body,
        severity="WARNING",
        fields=fields,
        cfg=cfg,
        urlopen_fn=urlopen_fn,
    )


def notify_snapshot_published(
    manifest: Mapping[str, Any],
    *,
    cfg: Settings = settings,
    urlopen_fn: Callable[..., Any] | None = None,
) -> bool:
    """Gửi thông báo mức INFO sau khi Airflow công bố Snapshot mới thành công lên HDFS."""
    if not is_alerting_enabled(cfg):
        return False

    sha = str(manifest.get("checksum_sha256", ""))
    short_sha = f"{sha[:16]}…" if len(sha) > 16 else (sha or "N/A")
    fields = {
        "Mã bản chụp": str(manifest.get("snapshot_id", "?")),
        "Phiên dữ liệu (run_id)": str(manifest.get("run_id", "?")),
        "Giao dịch thành công": str(manifest.get("row_count", "?")),
        "Tổng doanh số VND": f"{manifest.get('total_amount_vnd', '?')} VND",
        "Checksum SHA-256": short_sha,
    }
    body = (
        "Airflow DAG report_snapshot_daily đã hoàn tất 5/5 tác vụ (Data Readiness Sensor READY "
        "+ Reconciliation Gate 6/6 PASS). Báo cáo Power BI Desktop đã sẵn sàng bấm Làm mới."
    )
    return send_alert(
        "Đã công bố Snapshot báo cáo mới lên HDFS",
        body,
        severity="INFO",
        fields=fields,
        cfg=cfg,
        urlopen_fn=urlopen_fn,
    )


def notify_snapshot_rolled_back(
    record: Mapping[str, Any],
    *,
    cfg: Settings = settings,
    urlopen_fn: Callable[..., Any] | None = None,
) -> bool:
    """Gửi thông báo mức INFO sau khi khôi phục nguyên tử bản dự phòng *.prev.* thành công."""
    if not is_alerting_enabled(cfg):
        return False

    fields = {
        "Bản chụp cũ": str(record.get("from_snapshot_id", "?")),
        "Khôi phục sang": str(record.get("to_snapshot_id", "?")),
        "Số dòng / Tổng VND": (
            f"{record.get('row_count', '?')} GD | {record.get('total_amount_vnd', '?')} VND"
        ),
        "Lý do": str(record.get("reason", "Khôi phục thủ công")),
    }
    body = (
        "Đã xác thực SHA-256 hợp lệ và khôi phục bản dự phòng *.prev.* lên thư mục published/. "
        "Bấm Làm mới trên Power BI Desktop để đồng bộ lại báo cáo."
    )
    return send_alert(
        "Đã khôi phục (Rollback) Snapshot báo cáo thành công",
        body,
        severity="INFO",
        fields=fields,
        cfg=cfg,
        urlopen_fn=urlopen_fn,
    )
