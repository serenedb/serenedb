"""Scan for hard-coded API keys, tokens, and private keys."""

import re

PATTERNS = [
    ("AWS access key", ("AKIA", "ASIA"), re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("GitHub token", ("ghp_", "gho_", "ghu_", "ghs_", "ghr_"), re.compile(r"\bgh[pousr]_[A-Za-z0-9]{36,}\b")),
    ("GitHub fine-grained PAT", ("github_pat_",), re.compile(r"\bgithub_pat_[A-Za-z0-9_]{82}\b")),
    ("Slack token", ("xox",), re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{10,}\b")),
    ("Stripe secret key", ("k_live_", "k_test_"), re.compile(r"\b(?:sk|rk)_(?:live|test)_[A-Za-z0-9]{24,}\b")),
    ("Google API key", ("AIza",), re.compile(r"\bAIza[0-9A-Za-z_\-]{35}\b")),
    ("OpenAI key", ("sk-",), re.compile(r"\bsk-(?:proj-)?[A-Za-z0-9_\-]{32,}\b")),
    ("Anthropic key", ("sk-ant-",), re.compile(r"\bsk-ant-[A-Za-z0-9_\-]{32,}\b")),
    ("Hugging Face token", ("hf_",), re.compile(r"\bhf_[A-Za-z0-9]{30,}\b")),
    ("npm token", ("npm_",), re.compile(r"\bnpm_[A-Za-z0-9]{36}\b")),
    ("PyPI token", ("pypi-",), re.compile(r"\bpypi-AgEIcHlwaS5vcmc[A-Za-z0-9_\-]{50,}\b")),
    ("JWT", ("eyJ",), re.compile(r"\beyJ[A-Za-z0-9_\-]{10,}\.eyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\b")),
]

EXCEPTIONS = {
    "scripts/check_api_keys.py",
    # Cloud-storage cookbook docs and the SigV4 test vectors use AWS's canonical placeholder credentials
    # (AKIAIOSFODNN7EXAMPLE / wJalrXUtnFEMI...EXAMPLEKEY), not real secrets.
    "tests/server/remote/cloud/aws/sigv4_test.cpp",
    "tests/sqllogic/sdb/pg/site_docs/data/object-storage/google-cloud-storage.test",
    "tests/sqllogic/sdb/pg/site_docs/data/formats/iceberg.test",
}


def check(source):
    if source.path in EXCEPTIONS:
        return
    for name, words, regex in PATTERNS:
        if any(word in source.text for word in words):
            for m in regex.finditer(source.text):
                yield source.line(m.start()), (
                    f"{name}: {m.group(0)[:12]}... (a false positive is redacted or listed in scripts/check_api_keys.py)")
