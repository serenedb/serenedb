from sqllogic_gen import Test

t = Test("Reject malformed S3 endpoints before sending a request.")
t.statement("SET http_retries = 0;")


def reject(sql, message):
    t.statement(f"{sql}\n----\ndb error: ERROR: {message}\n", "statement error")


reject("SET s3_url_style = 'Path';",
       "Invalid S3 URL style 'Path': expected 'vhost', 'virtual', 'path', "
       "or an empty string")
t.statement("SET s3_endpoint = '';")
reject("SELECT * FROM read_blob('r2://bucket/key');",
       "R2 requires an endpoint; set ACCOUNT_ID or ENDPOINT in the R2 secret")

for endpoints, message in (
    (["s3://host"], "Unsupported S3 endpoint scheme 's3'"),
    (["http://", "https:///path"], "S3 endpoint authority cannot be empty"),
    (["host?x=1", "host#fragment"],
     "S3 endpoints cannot contain a query string or fragment"),
    (["user:pass@host"], "S3 endpoints cannot contain user information"),
    (["host name"], "Invalid S3 endpoint host"),
    ([":90"], "S3 endpoint host cannot be empty"),
    (["::1"], "IPv6 S3 endpoints must use brackets"),
    (["[::1", "[:::]"], "Invalid bracketed IPv6 S3 endpoint"),
    (["[::1]extra"], "Invalid bracketed IPv6 S3 endpoint authority"),
    (["host/a/../b", "host/./b"],
     "S3 endpoint paths cannot contain '.' or '..' segments"),
    (["host/path%0x"], "S3 endpoint paths contain an invalid percent escape"),
    ([r"host/a\b"], "S3 endpoint paths cannot contain backslashes"),
):
    for endpoint in endpoints:
        t.statement(f"SET s3_endpoint = '{endpoint}';")
        reject("SELECT * FROM read_blob('s3://bucket/key');", message)

for endpoint in ("bad:port", "host:0", "host:65536", "host:", "[::1]:-1"):
    port = endpoint.rsplit(":", 1)[1]
    t.statement(f"SET s3_endpoint = '{endpoint}';")
    reject("SELECT * FROM read_blob('s3://bucket/key');",
           f"Invalid S3 endpoint port '{port}'")

t.write()
