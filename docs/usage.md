# 连接与远程任务

## 服务器配置

下面是插件设置中 `servers` 的最小示例。示例域名仅作演示。使用非标准端口时请显式填写，插件默认传入 22。

```json
{
  "servers": [
    {
      "id": "gpu-demo",
      "name": "GPU Demo",
      "host": "gpu.example.org",
      "port": 22,
      "user": "demo",
      "auth": "agent",
      "notes": "训练任务请走队列。先检查可用磁盘空间。"
    }
  ]
}
```

`ssh_hosts` 列出可用服务器，`ssh_check` 检查连接和生效的路由。使用密码登录时，选择 `password`，在设置页保存凭据，配置中只填 `credentialRef` 引用。

| route | 用途 | 附加字段 |
| --- | --- | --- |
| `ssh-config` | 默认使用本机 SSH 路由 | 无 |
| `direct` | 忽略本机 ProxyJump 和 ProxyCommand | 无 |
| `jump` | 经跳板机连接 | `jumpHost`，例如 `bastion` |
| `socks5` | 通过支持 SOCKS5 的 nc 转发 | `socks5Proxy`，例如 `127.0.0.1:1080` |
| `command` | 自定义本机代理命令 | `proxyCommand`，仅使用可信命令 |

## 会话和工作区

同一对话在同一台服务器上复用 Shell，工作目录和导出的变量会保留到 Shell 退出或重置。执行一次性命令可给 `ssh_run` 传 `fresh: true`。需要交互式终端的程序请在独立 SSH 终端运行。

用 `remote_workspace` 的 `bind` 操作绑定服务器和项目绝对路径。编辑前先用 `remote_read` 读取当前版本，发生版本冲突时重新读取并核对差异。解绑只移除本地绑定，远端文件会保留。

插件默认将实验工作流建议加入系统提示。可以用 `projectGuidance` 替换建议，或将 `experimentGuidance` 设为 `false` 关闭。项目说明和服务器的 `notes` 都应按可提供给模型的内容编写。

## 队列与取消

- `ssh_exec_bg` 提交单个任务，`ssh_batch` 将多个任务合并为一个 DSH 后台任务。后台任务应显式指定工作目录和环境，别依赖交互会话里的 `cd` 或 `export`。
- 省略 `gpu` 会作为非 GPU 任务直接启动。申请 GPU 后，远端队列根据可用显存、共享策略和卡数限制分配资源。可用 `ssh_queue` 的 `status` 和 `policy` 查看负载与策略。
- 默认的 `detach` 模式允许任务在 DSH 退出后继续运行。要停止任务，请在任务管理面板取消或调用 `ssh_job_kill`，再用 `ssh_job_status` 核实结果。
- 远端 Python 程序、队列状态和任务日志保存在 `~/.dsh/remote/` 下。队列服务通过 Unix socket 通信。排查启动失败时检查 Python 3、目录权限、磁盘空间和 `~/.dsh/remote/run/broker.log`。分享日志前请删除账号、地址、路径和命令中的敏感参数。

## 批量提交示例

以下是传给 `ssh_batch` 的工具参数。先用 `ssh_hosts` 确认服务器 ID，再将 `cwd` 换成实际的远端项目目录。示例假设训练脚本支持 `--seed`，并且各次实验会写入不同的输出目录。

```json
{
  "server": "gpu-demo",
  "label": "三组随机种子对照实验",
  "cwd": "/home/demo/project",
  "on_failure": "continue",
  "members": [
    {
      "label": "seed-1",
      "command": "python train.py --seed 1",
      "gpu": { "mode": "exclusive", "count": 1 }
    },
    {
      "label": "seed-2",
      "command": "python train.py --seed 2",
      "gpu": { "mode": "exclusive", "count": 1 }
    },
    {
      "label": "seed-3",
      "command": "python train.py --seed 3",
      "gpu": { "mode": "exclusive", "count": 1 }
    }
  ]
}
```

把 GPU 需求写在每个成员的 `gpu` 里。若某个成员只做轻量评测，可以单独改为 `{"mode":"shared","vram_mb":8192}`。`vram_mb` 用于估算任务能否放到某张卡上，不能限制程序实际分配的显存。

提交成功后会返回批次标识 `batch_id`、DSH 后台任务标识 `job_id` 和各成员的 `task_id`。成员序号从 0 开始。

| 想做什么 | 调用方式 |
| --- | --- |
| 看整批进度 | 无参数调用 `ssh_job_status`，在本会话的结果中按 `job_id` 找到该批次 |
| 查看第二组实验的日志 | 向 `ssh_job_log` 传入 `job_id` 和 `member: "1"` |
| 只取消第二组实验 | 向 `ssh_job_kill` 传入 `job_id` 和 `member: "1"`，也可将 `member` 换成对应的 `task_id` |
| 取消整批剩余任务 | 向 `ssh_job_kill` 传入 `job_id`，省略 `member` |

成员之间没有执行顺序保证。若评测必须读取训练产物，等训练成功后再提交评测，或在同一条命令中用 `&&` 串联两个步骤。
