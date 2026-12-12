import os
from uuid import uuid4

import pytest

from mcp_storage import Storage


@pytest.fixture(params=["sqlite", "postgres"] if os.getenv("MCS_TEST_POSTGRES") else ["sqlite"])
def db_url(request):
    return os.environ["MCS_TEST_POSTGRES"] if request.param == "postgres" else None


@pytest.fixture
def factory(tmp_path, db_url):
    opened = []
    name = "test-" + uuid4().hex

    def make(space=name, **options):
        s = Storage(tmp_path, namespace=space, database_url=db_url, **options)
        opened.append(s)
        return s

    yield make
    for s in opened:
        s.close()
