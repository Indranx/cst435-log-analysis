"""
Column definitions + the log-line regex for NASA HTTP access logs.

Format is NCSA *Common* Log Format (no referrer / user-agent fields):

    host ident authuser [dd/Mon/yyyy:HH:mm:ss -0400] "METHOD /url PROTO" status bytes

`bytes` is "-" when no body was returned. The request field is occasionally
malformed (empty, truncated, or containing stray quotes/multi-byte bytes), so
it is captured loosely and split afterwards.

Python 3.8 runtime: no PEP 604 unions / bare generics in this package.
"""

# Groups: 1=host (captured only to anchor the match; NEVER selected downstream),
#         2=timestamp, 3=request line, 4=status, 5=bytes
LOG_PATTERN = r'^(\S+) \S+ \S+ \[([^\]]+)\] "([^"]*)" (\d{3}) (\S+)\s*$'

TIMESTAMP_FORMAT = "dd/MMM/yyyy:HH:mm:ss Z"

# Output columns of parse_logs(), in order. `host` is deliberately absent
# (privacy policy: dropped at parse time, not in individual analyses).
PARSED_COLUMNS = ["timestamp", "method", "url", "protocol", "status", "bytes"]
