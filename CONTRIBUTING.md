# 开发与测试

入口在 `lib/index.js`，设置和侧栏在 `lib/client.js`。SSH 传输由 `lib/ssh.js` 处理。远程工具和队列客户端在 `lib/remote/`，远端程序是 `runner/runner.py`。

## 离线测试

准备 Node.js、pnpm、Bash、Python 3、Git 和 OpenSSH。在项目根目录运行以下命令，无需配置服务器。

```sh
pnpm install --frozen-lockfile
pnpm test
```

## 可选的真机测试

只使用获授权的隔离测试账号。测试会部署远端程序、创建和删除文件，部分套件会启动任务或保留队列服务。先用 SSH 验证主机指纹和免密登录。以下命令只运行远程工作区测试。

```sh
DSH_SSH_LIVE=1 \
DSH_SSH_LIVE_SERVERS='[{"id":"gpu-demo","host":"gpu.example.org","user":"demo","port":22}]' \
pnpm run test:live
```

把最后一行改成 `node test/queue.live.mjs` 可单独测试队列。队列、Shell、工具层和传输测试使用列表中的第一台主机。其他真机套件可遍历多台主机。

## 提交改动

为行为变化补充离线测试。提交前检查 `git diff --cached` 和 `npm pack --dry-run`。测试样例使用虚构的账号、主机和设备标识。请勿在 issue、截图或测试输出中公开真实配置、凭据、任务日志或未脱敏的 GPU UUID。
