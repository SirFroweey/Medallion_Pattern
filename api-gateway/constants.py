"""Source API gateway constants."""

MIB = 1024 * 1024
DEFAULT_MAX_RESPONSE_BYTES = 16 * MIB
MAX_RESPONSE_BYTES_LIMIT = 64 * MIB
PROVIDER_TIMEOUT_SECONDS = 20
ALLOWED_SCHEMES = frozenset({"http", "https"})
DEFAULT_PORTS = {"http": 80, "https": 443}
# Keys a provider uses to say there is another page; a single-page adapter must refuse those responses.
NEXT_PAGE_KEYS = frozenset({"next", "nextOffset", "next_page"})

PAGE_LIMIT_MAX = 100
DUMMYJSON_PAGE_SIZE = 100
