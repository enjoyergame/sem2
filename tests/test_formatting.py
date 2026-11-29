from p2pshare.ui.formatting import ProgressTracker, format_duration, format_size


def test_format_size():
    assert format_size(0) == "0 Б"
    assert format_size(1023) == "1023 Б"
    assert format_size(1024) == "1.0 КБ"
    assert format_size(1536) == "1.5 КБ"
    assert format_size(5 * 1024**2) == "5.0 МБ"
    assert format_size(3 * 1024**3) == "3.0 ГБ"


def test_format_duration():
    assert format_duration(0) == "0 с"
    assert format_duration(42) == "42 с"
    assert format_duration(125) == "2 мин 5 с"
    assert format_duration(3700) == "1 ч 1 мин"
    assert format_duration(-5) == "0 с"


def test_tracker_shows_speed_and_eta():
    now = 100.0
    tracker = ProgressTracker(clock=lambda: now)
    tracker.update(0, 10 * 1024**2)
    now += 2.0
    text = tracker.update(2 * 1024**2, 10 * 1024**2)  # 1 МБ/с, осталось 8 МБ
    assert "20.0%" in text
    assert "1.0 МБ/с" in text
    assert "осталось 8 с" in text


def test_tracker_first_sample_has_no_speed():
    tracker = ProgressTracker(clock=lambda: 5.0)
    text = tracker.update(0, 1000)
    assert "/с" not in text and "осталось" not in text


def test_tracker_window_forgets_old_samples():
    now = 0.0
    tracker = ProgressTracker(window=3.0, clock=lambda: now)
    tracker.update(0, 10_000)
    now = 10.0
    tracker.update(5_000, 10_000)  # старый отсчёт выпал из окна
    now = 11.0
    text = tracker.update(6_000, 10_000)  # в окне: 5000 → 6000 за 1 с
    assert "1000 Б/с" in text


def test_tracker_done_and_empty_file():
    tracker = ProgressTracker(clock=lambda: 1.0)
    assert "100.0%" in tracker.update(0, 0)  # пустой файл — сразу 100 %
    now = 3.0
    tracker2 = ProgressTracker(clock=lambda: now)
    tracker2.update(0, 100)
    now = 4.0
    assert "осталось" not in tracker2.update(100, 100)