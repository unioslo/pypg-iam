import asyncio
from contextlib import asynccontextmanager, contextmanager
from unittest.mock import patch

from iam.async_pgiam import AsyncDb
from iam.pgiam import Db


class _FakeResult:
    def __init__(self, row):
        self._row = row

    def fetchone(self):
        return self._row


class _FakeSyncSession:
    def __init__(self):
        self.rank_calls = []
        self._id_counter = 0

    def execute(self, statement, params=None):
        sql = str(statement)
        if "select count" in sql.lower() or "exists" in sql.lower():
            return _FakeResult((False,))
        if "capability_grant_id" in sql and "from capabilities_http_grants" in sql:
            self._id_counter += 1
            return _FakeResult((f"grant-id-{self._id_counter}",))
        if "capability_grant_rank_set" in sql:
            self.rank_calls.append(sql)
            return _FakeResult((None,))
        return _FakeResult((None,))


def _sample_grants():
    return [
        {
            "capability_names_allowed": ["cap1"],
            "capability_grant_name": "g1",
            "capability_grant_hostnames": ["example.org"],
            "capability_grant_namespace": "ns1",
            "capability_grant_http_method": "GET",
            "capability_grant_uri_pattern": "^/a$",
            "capability_grant_required_groups": ["grp1"],
        },
        {
            "capability_names_allowed": ["cap1"],
            "capability_grant_name": "g2",
            "capability_grant_hostnames": ["example.org"],
            "capability_grant_namespace": "ns1",
            "capability_grant_http_method": "GET",
            "capability_grant_uri_pattern": "^/b$",
            "capability_grant_required_groups": ["grp1"],
        },
        {
            "capability_names_allowed": ["cap1"],
            "capability_grant_name": "g3",
            "capability_grant_hostnames": ["example.org"],
            "capability_grant_namespace": "ns2",
            "capability_grant_http_method": "POST",
            "capability_grant_uri_pattern": "^/c$",
            "capability_grant_required_groups": ["grp1"],
        },
    ]


def test_sync_grants_without_explicit_rank():
    fake_session = _FakeSyncSession()

    @contextmanager
    def fake_scope(_engine, _identity=None):
        yield fake_session

    db = Db.__new__(Db)
    db.engine = None
    with patch("iam.pgiam.session_scope", fake_scope):
        result = db.capabilities_http_grants_sync(_sample_grants())

    assert result["inserts"] == ["g1", "g2", "g3"]
    assert fake_session.rank_calls == [
        "select capability_grant_rank_set('grant-id-1', '1')",
        "select capability_grant_rank_set('grant-id-2', '2')",
        "select capability_grant_rank_set('grant-id-3', '1')",
    ]


def test_async_grants_without_explicit_rank():
    rank_calls = []
    id_counter = {"n": 0}

    @asynccontextmanager
    async def fake_async_scope(_engine, _identity=None):
        yield object()

    async def fake_exec_sql(self, query, params=None, fetch=True, session=None, **kwargs):
        q = str(query).lower()
        if "select count" in q or "exists" in q:
            return [(False,)]
        if "capability_grant_id" in q and "from capabilities_http_grants" in q:
            id_counter["n"] += 1
            return [(f"async-id-{id_counter['n']}",)]
        if "capability_grant_rank_set" in q:
            rank_calls.append(str(query))
            return []
        return []

    db = AsyncDb.__new__(AsyncDb)
    db.engine = None
    with (
        patch("iam.async_pgiam.async_session_scope", fake_async_scope),
        patch.object(AsyncDb, "exec_sql", fake_exec_sql),
    ):
        result = asyncio.run(db.capabilities_http_grants_sync(_sample_grants()))

    assert result["inserts"] == ["g1", "g2", "g3"]
    assert rank_calls == [
        "select capability_grant_rank_set('async-id-1', '1')",
        "select capability_grant_rank_set('async-id-2', '2')",
        "select capability_grant_rank_set('async-id-3', '1')",
    ]
