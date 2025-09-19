import requests


def format_size_limit(max_bytes: int) -> str:
    if max_bytes % (1024 * 1024) == 0:
        return f"{max_bytes // (1024 * 1024)}MB"
    if max_bytes % 1024 == 0:
        return f"{max_bytes // 1024}KB"
    return f"{max_bytes}B"


def fetch_text_limit(url: str, max_bytes: int, timeout: int = 30) -> str:
    r = requests.get(url, timeout=timeout, allow_redirects=True)
    r.raise_for_status()
    raw = r.text
    if len(raw.encode("utf-8")) > max_bytes:
        raise ValueError(
            f"Fetched content exceeds {format_size_limit(max_bytes)} limit."
        )
    return raw

