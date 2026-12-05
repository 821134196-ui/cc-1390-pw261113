#!/usr/bin/env bash
# =============================================================================
# 追加写块卷 + GC 调度对比：一键复现全部验证与测量
#
#   1. 字节码编译检查
#   2. 单元/集成测试（含 tests/test_engine.py 中真实 SIGKILL 的
#      crash_test.py --quick 集成用例）
#   3. 完整断点回收演示：两个周期的真实 SIGKILL(-9) + 恢复 + 续跑 + 二次重开
#   4. 持续覆盖基准矩阵：3 重复 × 3 场景 × 2 策略（每作业独立子进程 + 看门狗）
#   5. 生成中文报告 REPORT.md、dashboard.html 与零依赖 SVG 图表
#
# 仅依赖 Python 3.11 标准库。所有数据文件都是真实磁盘文件
# （segments/seg-XXXX.blk、mapping/snapshot.bin + wal.log、
#  gc/gc-checkpoint.log）。
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
PY="${PYTHON:-python3}"

echo "== [1/5] 语法编译检查 =="
$PY -m py_compile blockvolume/*.py scripts/*.py tests/*.py

echo "== [2/5] 单元测试 + 崩溃脚本集成测试（crash_test --quick） =="
$PY -m unittest discover -s tests -v

echo "== [3/5] 完整 SIGKILL/恢复演示（2 个周期，产物 results/crash_test.json） =="
$PY scripts/crash_test.py --out results/crash_test.json

echo "== [4/5] 基准矩阵（--reps 3；每作业 600s 子进程看门狗） =="
$PY scripts/run_bench.py --reps 3 --job-timeout 600

echo "== [5/5] 生成中文报告与 SVG 图表 =="
$PY scripts/make_report.py

echo
echo "全部完成："
echo "  中文报告   results/REPORT.md"
echo "  仪表盘     results/dashboard.html"
echo "  图表       results/charts/*.svg"
echo "  基准聚合   results/bench.json"
echo "  崩溃证据   results/crash_test.json"
echo "  逐作业数据 results/bench/runs/*.json"
echo "  事故证据   results/diag/wedge-evidence/"
