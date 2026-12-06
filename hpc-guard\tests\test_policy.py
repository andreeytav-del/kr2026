from controller.policy import Baseline, Features, StateMachine, conditions


def test_normal_no_action():
    baseline = Baseline(msg_rate=100.0, call_duration_ms=10.0)
    features = Features(msg_rate=110.0, call_duration_ms=11.0, pending_sends=0)
    assert sum(conditions(features, baseline).values()) <= 1


def test_critical_requires_three_windows():
    machine = StateMachine()
    assert machine.step(3) == "NORMAL"
    assert machine.step(3) == "NORMAL"
    assert machine.step(3) == "CRITICAL"


def test_recovery_takes_six_windows():
    machine = StateMachine()
    for _ in range(3):
        machine.step(3)
    for _ in range(5):
        assert machine.step(0) == "CRITICAL"
    assert machine.step(0) == "NORMAL"


def test_single_spike_ignored():
    machine = StateMachine()
    assert machine.step(3) == "NORMAL"
    assert machine.step(0) == "NORMAL"


def test_three_conditions():
    baseline = Baseline(msg_rate=100.0, call_duration_ms=10.0)
    features = Features(msg_rate=250.0, call_duration_ms=20.0, pending_sends=60)
    assert sum(conditions(features, baseline).values()) == 3
