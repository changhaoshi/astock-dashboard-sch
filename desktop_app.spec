# -*- mode: python ; coding: utf-8 -*-
"""
PyInstaller 打包配置（股票交易工作台）

产物：dist/股票交易工作台.app（macOS）/ dist/AStockDashboard（Windows/Linux）

命名约定：
  · macOS 用户可见名称统一为「股票交易工作台」。
  · EXE / COLLECT 的内部名仍用 AStockDashboard —— Windows 云构建工作流、
    --selftest 与启动脚本都按这个目录名定位可执行文件，改名会破坏跨平台链路。
  · 运行时数据统一写在 data_sources.data_root()，不在 bundle 内，也不随包分发。

关键点：
  · index.html 与 vendor/ 需随包分发 —— 但 index.html 里 ECharts 已内联，
    因此 vendor 仅在需要重新生成页面时才有；仍一并打包以备万一。
  · 页面含实时看盘 / 今日复盘 / 历史复盘三个 tab；watch_verify 与
    review_backfill 必须在 hiddenimports 里，否则复盘接口会因缺模块报 500。
"""

import os
import sys

block_cipher = None

BASE = os.path.abspath(SPECPATH)

datas = [
    (os.path.join(BASE, "index.html"), "."),
    (os.path.join(BASE, "vendor"), "vendor"),
]

# pywebview 各平台 GUI 后端依赖完全不同，必须按目标平台条件化，
# 否则会出现两种失败：
#   · 在 macOS 上打包时若列入 Windows 专有的 clr → 报 ModuleNotFound
#   · 在 Windows 上打包时若只有 cocoa → 运行时找不到 edgechromium 后端
#
#   macOS   → cocoa   : objc / AppKit / Foundation / WebKit / PyObjCTools
#   Windows → edgechromium（首选，WebView2）/ winforms（备选，IE 内核）: clr / System / winreg
#   Linux   → gtk     : gi（PyGObject，需系统级 GTK 开发库）
if sys.platform == "darwin":
    gui_backends = [
        "webview.platforms.cocoa",
        "objc",
        "Foundation",
        "AppKit",
        "WebKit",
        "Quartz",
        "PyObjCTools",
        "UniformTypeIdentifiers",
    ]
elif sys.platform == "win32":
    gui_backends = [
        "webview.platforms.edgechromium",
        "webview.platforms.winforms",
        "clr",
        "System",
        "winreg",
    ]
elif sys.platform.startswith("linux"):
    gui_backends = [
        "webview.platforms.gtk",
        "gi",
    ]
else:
    gui_backends = []

hiddenimports = [
    "webview",
    "bottle",
    # utf8_stdout 被 server / data_sources / backfill_history 以模块名导入，
    # PyInstaller 的静态分析通常能发现，但显式声明更保险
    # （否则 Windows 上会因缺模块导致启动即崩）。
    "utf8_stdout",
    # 自选验证引擎与历史分级回补由 server.py 顶层导入，显式声明避免打包漏模块
    "watch_verify",
    "strategy_track",
    "review_backfill",
    # 策略池全市场扫描器（尾盘决策 + 复盘页策略池选股）
    "pool_screen",
    # 日内做T信号监控（5m背离+量价，1m确认，价差追踪）
    "day_trade",
    # 集合竞价监控（全市场榜 + 过程快照 + 关注标的）
    "auction",
    # 逐分钟封板家数采样（情绪拐点曲线）
    "limit_minute",
    # ST 涨跌停家数补充（池子不含 ST）
    "limit_extra",
] + gui_backends

a = Analysis(
    [os.path.join(BASE, "desktop_app.py")],
    pathex=[BASE],
    binaries=[],
    datas=datas,
    hiddenimports=hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=[
        # 减小体积：这些用不到
        "tkinter", "matplotlib", "numpy", "pandas", "PIL",
        "test", "unittest", "pydoc_data",
    ],
    win_no_prefer_redirects=False,
    win_private_assemblies=False,
    cipher=block_cipher,
    noarchive=False,
)

pyz = PYZ(a.pure, a.zipped_data, cipher=block_cipher)

exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    # 内部可执行名保持不变，兼容 Windows 云构建 / --selftest / 启动脚本
    name="AStockDashboard",
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    console=False,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
)

coll = COLLECT(
    exe,
    a.binaries,
    a.zipfiles,
    a.datas,
    strip=False,
    upx=False,
    upx_exclude=[],
    name="AStockDashboard",
)

if sys.platform == "darwin":
    app = BUNDLE(
        coll,
        name="股票交易工作台.app",
        icon=None,
        bundle_identifier="com.workbuddy.astock.dashboard",
        info_plist={
            "CFBundleName": "股票交易工作台",
            "CFBundleDisplayName": "股票交易工作台",
            "CFBundleShortVersionString": "1.0.0",
            "CFBundleVersion": "1.0.0",
            "NSHighResolutionCapable": True,
            "LSMinimumSystemVersion": "10.13",
            "NSAppTransportSecurity": {
                # 允许访问明文 HTTP（本应用只访问 127.0.0.1 本地服务）
                "NSAllowsLocalNetworking": True,
            },
        },
    )
