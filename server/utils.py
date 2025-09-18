import requests

def fetch_text_limit(url: str, max_bytes: int, timeout: int = 30) -> str:
    r = requests.get(url, timeout=timeout, allow_redirects=True)
    r.raise_for_status()
    raw = r.text
    if len(raw.encode("utf-8")) > max_bytes:
        raise ValueError(f"Fetched content exceeds {max_bytes//1024}KB limit.")
    return raw

