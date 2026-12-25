# dsh-plugin-ssh

在 DeepSeek Harness 里通过 SSH **一次提交多组实验，让远端服务器自动排队、分配 GPU，整批结束后再通知你**。也可以实时查看显卡占用、运行命令和编辑远程项目。

比如，你有 3 组训练要跑，服务器现在只有 1 张空卡。可以直接在 DSH 对话里说：

> 在 gpu-demo 的已绑定项目里，用 ssh_batch 一次提交 3 个训练任务，分别运行 `python train.py --seed 1`、`python train.py --seed 2` 和 `python train.py --seed 3`。每个任务独占一张 GPU，没空卡就排队。全部结束后，汇总每个 seed 的退出状态和验证集指标。

在队列策略允许的情况下，第一组先启动，另外两组等待。中途有其他卡空出来，后续实验就能并行跑。默认情况下，关闭 DSH 后，远端仍会继续调度和执行。

[安装与连接](#安装) · [批量提交参数示例](docs/usage.md#批量提交示例)

## GPU 排队

单个长任务用 `ssh_exec_bg`，一组实验用 `ssh_batch`。**只有显式申请 GPU 才会进入 GPU 调度**，命令里写了 `python train.py` 也不会自动申请显卡。

| 需求 | `gpu` 参数 | 何时启动 |
| --- | --- | --- |
| 单卡训练 | `{"mode":"exclusive","count":1}` | 有一张完全空闲的卡时 |
| 双卡训练 | `{"mode":"exclusive","count":2}` | 同时有两张完全空闲的卡时 |
| 共享显卡跑评测 | `{"mode":"shared","vram_mb":8192}` | 可用显存满足预计用量和安全余量，且未超过共享上限时 |

默认由服务器选卡。指定 `cards: [0, 1]` 后只会在这两张卡中选，其他卡空闲也不会改用。想知道任务为什么还没启动，可以问「查看 gpu-demo 的队列、显卡占用和我的任务等待原因」。

## 批量提交

- **同一台服务器一次提交 1–32 个任务。** 每个成员独立排队，可以分别指定命令、环境和 GPU 需求，适合多随机种子、超参数搜索和批量评测。
- **整批只占一个 DSH 后台任务。** 全部成员结束后只唤醒一次。中途可以按成员查看日志或取消单个任务，无需停止整批。
- **可选失败策略。** 默认 `continue` 让其余实验继续。设置 `on_failure: "stop"` 后，检测到失败时会取消还在排队的成员，已启动的成员继续运行。

## 界面预览

| 显卡占用 | 远程工作区与任务队列 |
| :---: | :---: |
| [![查看每张卡的显存、利用率和温度](docs/images/gpu.png)](docs/images/gpu.png) | [![查看工作区绑定、各服务器的任务队列和最近操作](docs/images/workspace.png)](docs/images/workspace.png) |

以上为基于实际截图制作的脱敏示意图，点击可查看大图。

## 安装

需要 DeepSeek Harness `^0.3.0-rc.3`、Node.js `^24.22.3 || >=26.13.1`、pnpm 和系统 `ssh`。远程持久会话使用 Bash，工作区和任务队列需要远端有 Python 3。默认 GPU 查询使用 `nvidia-smi`。

下载并解压源码，在包含 `package.json` 的插件目录运行以下命令。将 `my-profile` 换成你在 DSH 中使用的配置名。

```sh
pnpm install --frozen-lockfile
dsh plugin --profile my-profile add "$PWD"
```

重新加载对应的 DSH 配置，在「设置 → SSH GPU 服务器」添加服务器。通过本地目录安装时请保留源码目录。

## 第一次连接

1. 在终端运行 `ssh demo@gpu.example.org`，换成自己的账号和地址。首次连接时向管理员核对主机指纹。
2. 在插件设置中填写相同的主机名、用户名和端口。认证选 `agent`，路由保留 `ssh-config`。如果使用 SSH 别名，在主机名中填别名。
3. 点击连通检测。成功后打开右侧 GPU 面板，或在对话中请求「列出 SSH 服务器，在刚添加的服务器上运行 hostname 和 pwd」。

连接成功但没有 GPU 数据时，先检查 `ssh demo@gpu.example.org nvidia-smi` 能否返回显卡信息。没有 GPU 的主机也可以运行命令和编辑文件。

## 常用操作

| 需求 | 在对话中试试 | 相关工具 |
| --- | --- | --- |
| 检查机器 | 先读服务器使用说明，再刷新显存、利用率和进程列表。 | `ssh_notes`、`ssh_gpu` |
| 运行短命令 | 进入项目目录，激活环境，再打印 Python 版本。 | `ssh_run`、`ssh_session` |
| 修改代码 | 绑定远程项目，找出学习率的定义，先给我看补丁。 | `remote_workspace`、`remote_grep`、`remote_patch` |
| 提交长任务 | 在项目目录后台运行 python train.py，申请一张独占 GPU。 | `ssh_exec_bg`、`ssh_batch` |
| 跟踪任务 | 看看任务是否还在排队，显示最新日志。 | `ssh_queue`、`ssh_job_status`、`ssh_job_log` |

**权限与数据**　插件以 SSH 账号的权限执行命令。工作区根目录不会限制任意 Shell 命令。请使用权限合适的账号，密码和私钥口令通过 DSH 凭据存储配置。服务器说明、命令输出和文件内容可能进入模型上下文，避免放入密钥或其他敏感信息。

[连接选项、任务生命周期和排错](docs/usage.md) · [开发与测试](CONTRIBUTING.md) · [MIT 许可证](LICENSE)
