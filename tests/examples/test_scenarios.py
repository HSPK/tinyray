import asyncio
import importlib
import pickle
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
import tinyray

from examples import dataloader_to_trainer as loader


def test_cached_engine_call_rejects_loading_and_old_weights(registry):
    engine = importlib.import_module("examples.02_weight_rollout").Engine()
    with tinyray.join("engine", slot=0, serves=engine) as me:
        engine.version = 2
        me.publish({"model_version": 2}, ready=True).flush()
        cached = tinyray.pool("engine").wait(model_version=2)[0]
        assert cached.generate("q", 2)["version"] == 2
        engine.version = None
        me.publish(ready=False).flush()
        assert cached.generate("q", 2) is None
        engine.version = 1
        me.publish({"model_version": 1}, ready=True).flush()
        assert cached.generate("q", 2) is None
        engine.version = 3
        me.publish({"model_version": 3}, ready=True).flush()
        assert cached.generate("q", 2)["version"] == 3


def test_rollout_cannot_pass_without_a_successful_call(monkeypatch):
    scenario = importlib.import_module("examples.02_weight_rollout")
    clock = Mock()
    clock.monotonic.side_effect = [0, 0, 7]
    engines = Mock()
    engines.all.return_value = [Mock(state={"model_version": 2})]
    engines.pick.return_value.generate.return_value = None
    monkeypatch.setattr(scenario, "time", clock)
    monkeypatch.setattr(tinyray, "join", lambda pool, *, slot: nullcontext(Mock()))
    monkeypatch.setattr(tinyray, "pool", lambda _: engines)
    with pytest.raises(RuntimeError, match="no engine served"):
        scenario.run_client([])
    engines.pick.return_value.generate.assert_called_once_with("q", min_version=2)


def test_departures_are_tied_to_original_owners_and_must_happen(monkeypatch):
    scenario = importlib.import_module("examples.08_leaving_vs_dying")
    crowd = Mock()
    crowd.wait.return_value = [
        SimpleNamespace(identity=f"owner-{name}", state={"name": name})
        for name in ("leave", "kill")
    ]
    snapshot = {"owner-kill": crowd.wait.return_value[1]}

    def until(predicate, *, timeout, describe):
        if not predicate(snapshot):
            raise TimeoutError(describe)

    crowd.until.side_effect = until
    monkeypatch.setattr(tinyray, "join", lambda pool, *, slot: nullcontext(Mock()))
    monkeypatch.setattr(tinyray, "pool", lambda _: crowd)
    with pytest.raises(TimeoutError, match="owner-kill"):
        scenario.run_observer(["2"])


def test_supervisor_does_not_replace_a_loading_owner(monkeypatch):
    scenario = importlib.import_module("examples.20_restart_supervisor")
    env, engine, trainer = Mock(), Mock(), Mock()
    pools = {"env": env, "engine": engine, "trainer": trainer}
    old, new = Mock(identity="old"), Mock(identity="new")
    env.wait.side_effect = [[old], [new]]
    engine.wait.side_effect = [[old], [new]]
    trainer.wait.return_value = [Mock(identity="t0"), Mock(identity="t1")]
    trainer.snapshot.return_value = []
    env.snapshot.return_value = {}
    # Present but not ready is not dead. It stays so for one observation.
    engine.all.return_value = []
    visible = [{"old": old}, {}]
    engine.snapshot.side_effect = lambda: visible.pop(0)
    fleet = Mock()
    fleet.endpoint = "example"
    fleet.wait_all.return_value = 0

    def spawn(_, *args, label):
        if label == "engine1":
            assert not visible, "spawned before the original identity left"

    fleet.spawn.side_effect = spawn
    monkeypatch.setattr(scenario, "Fleet", lambda **kw: nullcontext(fleet))
    monkeypatch.setattr(tinyray, "join", lambda pool, *, slot: Mock())
    monkeypatch.setattr(tinyray, "pool", pools.__getitem__)
    monkeypatch.setenv("TINYRAY_REGISTRY", "")
    assert scenario.driver() == 0
    assert not visible


def test_async_collector_wait_yields_to_the_loop_and_uses_its_result(monkeypatch):
    scenario = importlib.import_module("examples.11_async_collector")
    async_pool = Mock(spec=["await_ready"])
    scheduled = []

    async def delayed(**kw):
        loop = asyncio.get_running_loop()
        loop.call_soon(scheduled.append, True)
        await asyncio.sleep(0)
        return [SimpleNamespace(state={"loop": 1}, rollout=AsyncMock(return_value={"loop": 1}))]

    async_pool.await_ready = delayed
    sync = Mock()
    sync.pick.return_value.rollout.return_value = {"text": "ok"}
    monkeypatch.setattr(tinyray, "join", lambda pool, *, slot: nullcontext(Mock()))
    monkeypatch.setattr(tinyray, "apool", lambda _: async_pool)
    monkeypatch.setattr(tinyray, "pool", lambda _: sync)
    scenario.run_driver([])
    assert scheduled == [True]


def test_broken_trainer_round_never_publishes_done(monkeypatch, tmp_path):
    trainers, workers, me = Mock(), Mock(), Mock()
    original = [SimpleNamespace(slot=slot, incarnation=1) for slot in range(loader.WORLD)]
    trainers.all.return_value = original
    monkeypatch.setattr(tinyray, "join", lambda pool, *, slot: nullcontext(me))
    monkeypatch.setattr(tinyray, "pool", {"trainer": trainers, "dataworker": workers}.__getitem__)
    batch = tmp_path / "batch.pkl"
    batch.write_bytes(pickle.dumps({"shard": 0, "data": b"x"}))
    workers.pick.return_value.next_batch.return_value = {"path": batch, "bytes": 1}

    def publish(state, *, ready):
        if state.get("step") == 1:
            replacement = SimpleNamespace(slot=original[-1].slot, incarnation=2)
            trainers.all.return_value = [*original[:-1], replacement]

    me.publish.side_effect = publish
    with pytest.raises(RuntimeError, match=f"after 1/{loader.STEPS} batches"):
        loader.run_trainer(0, str(tmp_path))
    workers.pick.return_value.next_batch.assert_called_once_with(step=0)
    assert not any(call.args[0].get("done") for call in me.publish.call_args_list)


@pytest.mark.parametrize(
    "bad",
    [
        {"members_registered": 2},
        {"watchers_ready": 1},
        {"watcher_saw": 8},
        {"beats_failed": 1},
        {"beats_refused": 1},
        {"beats_unfinished": 1},
    ],
)
def test_partial_load_is_not_an_rss_sample(bad):
    scenario = importlib.import_module("examples.19_pool_size_guard")
    report = dict(
        members_registered=3,
        watchers_ready=2,
        watcher_saw=9,
        beats_failed=0,
        beats_refused=0,
        beats_unfinished=0,
    )
    with pytest.raises(RuntimeError, match="incomplete load"):
        scenario.check_load(report | bad, 3, 2, 9)


@pytest.mark.examples
def test_load_sample_confirms_each_generator_and_each_watcher():
    scenario = importlib.import_module("examples.19_pool_size_guard")
    _, members = scenario.measure(17, 7, seconds=5)
    assert members == 17
