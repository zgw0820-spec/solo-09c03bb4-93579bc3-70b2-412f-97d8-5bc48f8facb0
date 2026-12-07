"""仓库扫码终端 UDP 割接探测演练台。

模块划分：
- protocol: 探测包 JSON 线格式（编号、路径、发送墙钟）。
- echo_server: 共享 UDP 回声端（原样回显）+ 健康检查 HTTP。
- forwarder: 两路 UDP 转发器之一，带可在线配置的故障注入（慢回 / 丢包）。
- engine: FastAPI 背后的探测调度、时限判定与断流窗口分析（仅依赖 asyncio）。
- main: FastAPI 路由与单页演练界面。
"""

__version__ = "1.0.0"
