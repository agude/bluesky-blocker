"""The syntax of DIDs, the permanent identifiers of accounts.

Bluesky supports two methods, did:plc and did:web.
"""

import re

_LABEL_REST = r"(?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
# A handle is also a domain name.
DOMAIN_NAME = rf"(?:[A-Za-z0-9]{_LABEL_REST}\.)+[A-Za-z]{_LABEL_REST}"

# The group `host` is None for a did:plc. A real did:plc identifier has 24 characters. The
# length is not checked, so that short synthetic DIDs such as did:plc:alice are valid.
DID_PATTERN = re.compile(rf"did:plc:[a-z2-7]+|did:web:(?P<host>{DOMAIN_NAME})")
