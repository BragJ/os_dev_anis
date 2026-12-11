# 项目安全与工作区红线规范 (必须严格遵守)

1. **目录边界强制隔离**：
   - 你的工作目录严格限制在 `/data/dev_anis` 及其子目录内。
   - **严禁**未经用户明确许可读取、创建、修改或删除 `/data/dev_anis` 以外的任何文件或目录（包括 `/etc/`、`/usr/`、`/var/` 或其他项目目录）。
   - 如果某项任务（例如配置 `/etc/systemd/system/` 服务）必须操作 `/data/dev_anis` 以外的路径，必须先在 `/data/dev_anis` 内生成文件并**暂停执行、明确告知用户具体路径与命令，等待用户明确允许后**方可操作。

2. **EPICS PV 100% 严格只读**：
   - 仅允许使用 `epics.PV(..., auto_monitor=True)` 的 `.get()` 与 `.add_callback()` 监听读取。
   - **严禁**出现任何 `epics.caput`、`pv.put()` 或调用 `caput` 命令行工具的代码。所有本地修改仅写入 `/data/dev_anis/data/anis.db`。

3. **端口与进程安全**：
   - 本机 `8000` 端口已运行“智能中枢系统”，本项目固定使用 `0.0.0.0:8011` 端口。
   - 严禁占用 `8000` 端口，严禁执行 `pkill` / `killall` 等全局杀进程命令。

4. **Python 环境约定**：
   - 统一使用已创建的虚拟环境 `/data/dev_anis/venv_anis`（直接调用 `/data/dev_anis/venv_anis/bin/python` 和 `/data/dev_anis/venv_anis/bin/pip`）。
