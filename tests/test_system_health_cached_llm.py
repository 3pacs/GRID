"""Synthetic actual-source coverage; never import the application or providers.

Run directly with unittest or pytest. Every external dependency used by the
extracted route is fake. Scoped module replacement restores prior modules,
including preexisting package objects, on success and exceptions.
"""
from __future__ import annotations

import ast
from contextlib import contextmanager
from dataclasses import dataclass, field
import json
from pathlib import Path
import sys
import time
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import patch

from llm import liveness

ROOT = Path(__file__).resolve().parents[1]


def load_nodes(path, names, namespace):
    """Compile actual named definitions with no ambient top-level execution."""
    tree = ast.parse(path.read_text())
    nodes = [n for n in tree.body if getattr(n, 'name', None) in names]
    assert {n.name for n in nodes} == set(names)
    for node in nodes:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            node.decorator_list = []
    tree = ast.Module(body=[ast.ImportFrom(module='__future__', names=[ast.alias(name='annotations')], level=0), *nodes], type_ignores=[])
    exec(compile(ast.fix_missing_locations(tree), str(path), 'exec'), namespace)
    return namespace


def module(name, **values):
    result = ModuleType(name)
    result.__dict__.update(values)
    return result


class SchemaBase:
    def __init__(self, **values):
        self.__dict__.update(values)


class FakeConnection:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, statement):
        return SimpleNamespace(fetchone=lambda: (5,), scalar=lambda: True)


class FakeEngine:
    def __init__(self, checked_out=15, overflow=-5, fail=False):
        self.fail = fail
        self.pool = SimpleNamespace(size=lambda: 20, checkedout=lambda: checked_out,
                                    checkedin=lambda: 20-checked_out, overflow=lambda: overflow,
                                    _max_overflow=30)

    def connect(self):
        if self.fail:
            raise RuntimeError('synthetic database failure')
        return FakeConnection()


@contextmanager
def route_fixture(*, engine=None, thread_names=('ingestion',), systemd=False):
    engine = engine or FakeEngine()
    settings = SimpleNamespace(AGENTS_ENABLED=False, AGENTS_SCHEDULE_ENABLED=False,
                               audit_api_keys=lambda: {'synthetic': True})
    noop = lambda *args, **kwargs: None
    log = SimpleNamespace(debug=noop, warning=noop)
    pool = load_nodes(ROOT/'db.py', ['get_pool_stats'], {'get_pool_peak_checked_out': lambda: 0,
                       'get_checkout_attribution': lambda: {}})['get_pool_stats']
    schema = load_nodes(ROOT/'api/schemas/system.py', ['HealthResponse'], {'BaseModel': SchemaBase})['HealthResponse']
    robinhood = SimpleNamespace(**{k: False for k in ['configured', 'live', 'use_limit_orders']},
                               **{k: 0 for k in ['max_position_usd', 'max_drawdown_pct', 'max_daily_loss_pct',
                                    'max_orders_per_day', 'max_quote_age_s', 'max_spread_bps', 'limit_slippage_bps']}, mode='PAPER')
    calls = []
    def forbidden(*args, **kwargs):
        calls.append('forbidden_provider_probe')
        raise RuntimeError('forbidden synthetic provider probe')
    forbidden_router = module('llm.router', get_llm=forbidden, _create_client=forbidden)
    modules = {
        'config': module('config', settings=settings),
        'db': module('db', get_pool_stats=pool),
        'api': module('api'), 'api.main': module('api.main', _ws_clients=[]),
        'llm.router': forbidden_router,
        'trading': module('trading'),
        'trading.robinhood': module('trading.robinhood', get_robinhood_trader=lambda: robinhood),
        'threading': module('threading', enumerate=lambda: [SimpleNamespace(name=n) for n in thread_names]),
        'shutil': module('shutil', disk_usage=lambda _: SimpleNamespace(total=100, used=10, free=90)),
    }
    namespace = {'get_db_engine': lambda: engine, 'text': lambda s: s, 'log': log,
                 'HealthResponse': schema, '_systemd_service_active': lambda _: systemd,
                 'llm_health_state': liveness.health_state}
    source = ROOT/'api/routers/system.py'
    load_nodes(source, ['health'], namespace)
    with patch.dict(sys.modules, modules):
        with patch('requests.sessions.Session.request', side_effect=forbidden):
            yield namespace['health'], calls


class CachedHealthTests(unittest.TestCase):
    def setUp(self):
        patcher = patch.object(liveness, '_snapshot', None)
        patcher.start()
        self.addCleanup(patcher.stop)

    def see(self, *, age_s=0.0, provider='llamacpp_quick', suspects=(), **nodes):
        liveness._snapshot = {'provider': provider, 'nodes': nodes, 'suspects': list(suspects), 'checked_at': '2026-12-30T00:00:00+00:00',
                              'monotonic': time.monotonic() - age_s, 'max_age_s': 900.0}

    def test_reports_what_the_monitor_saw_without_any_call(self):
        cases = [(dict(llamacpp_quick='answering'), 'available', True),
                 (dict(llamacpp_quick='busy'), 'available', True),
                 # The fallback answering does not make the primary available.
                 (dict(llamacpp_quick='not_answering', llamacpp_oracle='answering'), 'unavailable', False),
                 (dict(llamacpp_oracle='answering'), 'unavailable', False),  # primary switched off
                 (dict(llamacpp_quick='answering', age_s=901.0), 'unknown', False),
                 (dict(llamacpp_quick='busy', suspects=['llamacpp_quick']), 'unknown', False),
                 (dict(llamacpp_quick='unsure'), 'unknown', False),
                 (dict(provider='ollama', llamacpp_quick='answering'), 'unknown', False)]
        for seen, state, available in cases:
            self.see(**seen)
            with self.subTest(seen=seen), route_fixture() as (health, calls):
                response = health()
                self.assertEqual((response.status, response.degraded_reasons), ('ok', []))
                self.assertIs(response.checks['llm_available'], available)
                llm = response.checks['llm']
                self.assertEqual(llm['state'], state)
                self.assertIs(llm['fresh'], seen.get('age_s', 0.0) <= 900)
                self.assertEqual(llm['nodes'], {k: v for k, v in seen.items() if k.startswith('llamacpp')})
                self.assertEqual(calls, [])

    def test_before_the_first_check_nothing_is_claimed(self):
        with route_fixture() as (health, calls):
            checks = health().checks
        self.assertEqual((checks['llm']['state'], checks['llm_available']), ('not_checked', False))
        self.assertEqual(calls, [])

    def test_essential_db_pool_and_scheduler_behavior(self):
        for engine, reason in [(FakeEngine(fail=True), 'database unreachable'),
                               (FakeEngine(checked_out=50, overflow=30), 'connection pool exhausted')]:
            with route_fixture(engine=engine) as (health, _):
                response = health()
                self.assertEqual(response.status, 'degraded')
                self.assertIn(reason, response.degraded_reasons)
        for checked_out, overflow in [(15, -5), (12, -10)]:
            with route_fixture(engine=FakeEngine(checked_out, overflow)) as (health, _):
                self.assertTrue(health().checks['pool_healthy'])
                self.assertEqual(health().checks['pool_size'], 20)
                self.assertEqual(health().checks['pool_checked_out'], checked_out)
                self.assertEqual(health().checks['pool_overflow'], overflow)
        with route_fixture(thread_names=()) as (health, _):
            response = health()
            self.assertEqual(response.status, 'degraded')
            self.assertIn("thread 'ingestion' not running", response.degraded_reasons)
        with route_fixture(thread_names=(), systemd=True) as (health, _):
            self.assertEqual(health().status, 'ok')

    def test_actual_response_consumers_preserve_absence(self):
        @dataclass
        class StepResult:
            name: str
            status: str
            latency_ms: float | None = None
            note: str = ''
            data: dict = field(default_factory=dict)
        smoke = load_nodes(ROOT/'scripts/smoke_dad_path.py', ['step_health'], {'StepResult': StepResult})['step_health']
        operator = (ROOT/'pwa/src/views/Operator.jsx').read_text()
        self.assertIn("{ key: 'llm_available', label: 'LLM', ok: health.checks?.llm_available }", operator)
        self.assertIn('background: sub.ok ? colors.green : colors.red', operator)
        schema = ast.parse((ROOT/'api/schemas/system.py').read_text())
        health_schema = next(n for n in schema.body if isinstance(n, ast.ClassDef) and n.name == 'HealthResponse')
        fields = {n.target.id: ast.unparse(n.annotation) for n in health_schema.body if isinstance(n, ast.AnnAssign)}
        self.assertEqual(fields, {'status': 'str', 'checks': 'dict[str, object]', 'degraded_reasons': 'list[str]'})
        for engine, expected in [(FakeEngine(), 'ok'), (FakeEngine(fail=True), 'degraded')]:
            with route_fixture(engine=engine) as (health, _):
                response = health()
                payload = json.loads(json.dumps(response.__dict__))
                self.assertIs(payload['checks']['llm_available'], False)
                self.assertEqual(payload['checks']['llm']['state'], 'not_checked')
                request_calls = []
                def request(*args, **kwargs):
                    request_calls.append((args, kwargs))
                    return SimpleNamespace(status_code=200, json=lambda: payload), 0
                result = smoke(SimpleNamespace(request=request), 5000)
                self.assertEqual(result.status, expected)
                self.assertIn('llm_available', result.data['not_ok'])
                self.assertEqual(request_calls, [(('GET', '/api/v1/system/health'), {'timeout_s': 5.0})])

    def test_scoped_modules_restore_on_success_and_exception(self):
        previous = dict(sys.modules)
        with route_fixture() as (health, _):
            health()
        self.assertEqual(dict(sys.modules), previous)
        with self.assertRaisesRegex(RuntimeError, 'synthetic teardown'):
            with route_fixture():
                raise RuntimeError('synthetic teardown')
        self.assertEqual(dict(sys.modules), previous)


if __name__ == '__main__':
    unittest.main(verbosity=2)
