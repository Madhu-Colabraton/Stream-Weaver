import requests

from stream_weaver.core.errors import FetchError


def format_size_limit(max_bytes: int) -> str:
    if max_bytes % (1024 * 1024) == 0:
        return f"{max_bytes // (1024 * 1024)}MB"
    if max_bytes % 1024 == 0:
        return f"{max_bytes // 1024}KB"
    return f"{max_bytes}B"


def fetch_text_limit(url: str, max_bytes: int, timeout: int = 30) -> str:
    response = None
    try:
        response = requests.get(url, timeout=timeout, allow_redirects=True)
        response.raise_for_status()
    except requests.RequestException as exc:
        message = f"Failed to fetch {url}"
        resp = getattr(exc, "response", None) or response
        if resp is not None and getattr(resp, "status_code", None) is not None:
            status = resp.status_code
            reason = getattr(resp, "reason", "")
            if reason:
                message = f"{message}: HTTP {status} {reason}"
            else:
                message = f"{message}: HTTP {status}"
        else:
            detail = str(exc).strip()
            if detail:
                message = f"{message}: {detail}"
        raise FetchError(message) from exc

    raw = response.text
    if len(raw.encode("utf-8")) > max_bytes:
        raise FetchError(
            f"Fetched content exceeds {format_size_limit(max_bytes)} limit."
        )
    return raw

