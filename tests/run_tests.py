"""S/Z 插件测试入口（无需框架）：python3 tests/run_tests.py

用法:
    python3 tests/run_tests.py                 # 测当前这份代码
    python3 tests/run_tests.py ./s ./z         # 可传多个插件目录（前后对比）
"""
import subprocess
import sys
import pathlib

HERE = pathlib.Path(__file__).resolve().parent
PLUGIN = HERE.parent

SUITES = ["test_logger_level_guard.py", "test_guard_await.py", "test_guard_known_media.py", "test_prefetch_timing.py", "test_prefetch_scope.py",
          "test_foreign_event.py", "test_queue_timing.py", "test_adaptive_merge.py", "test_adaptive_queue.py",
          "test_adaptive_integration.py", "test_media_access.py", "test_media_lifecycle.py", "test_media_tool_pipeline.py",
          "test_media_fixes.py", "test_empty_stop.py", "test_debounce_arrival_race.py",
          "test_forward_raw.py", "test_ignore_all_config.py",
          "test_wake_survives_empty_stop.py", "test_jev_decisions.py", "test_guard_sticker_bypass.py",
          "test_scenario_e2e.py", "test_rc1_compat.py", "test_mute_notice_perception.py", "test_poke_actor.py",
          "test_notice_injection_contract.py",
          "test_chat_env_render_contract.py",
          "test_supported_elements.py",
          "test_core_352_compat.py", "test_turn_gate.py",
          "test_history_speaker_format.py", "test_notice_batch_scope.py"]

rc = 0
for suite in SUITES:
    print(f"\n########## {suite} ##########")
    r = subprocess.call([sys.executable, str(HERE / suite), str(PLUGIN)])
    rc = rc or r
print("\n" + ("ALL TEST SUITES PASSED" if rc == 0 else "SOME TEST SUITES FAILED"))
sys.exit(rc)
