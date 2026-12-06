# Vagrant 运行指南

用 [Vagrantfile](Vagrantfile) 在 Ubuntu 虚拟机里测试 OMS，或者把交易所和每个 Raft 节点放到单独的虚拟机上。

> **验证状态**（2026-12-04）：在 Apple Silicon Mac 上用 Vagrant 2.4.9、VirtualBox 7.2.6 和 `bento/ubuntu-24.04`（202510.26.0）实际跑过第 0 到 6 节，节点数为 3。Linux（arm64）虚拟机里 `make test` 全部通过；第 3 到 5 节标注的预期输出与实测一致。**还没跑过**：第 7、8 节的删除和重建、3 以外的节点数、Parallels。

## 0. 准备

需要 Vagrant，以及一个虚拟机软件（默认用 VirtualBox）。在 macOS 上安装 Vagrant：

```bash
brew install --cask vagrant
```

确认两者都装好了：

```bash
vagrant --version
```

```bash
VBoxManage --version
```

安装包约 56 MB，安装时需要输入电脑密码。之后所有 `vagrant` 命令都在仓库根目录（`Vagrantfile` 所在目录）执行。第一次启动会下载系统镜像 `bento/ubuntu-24.04`（约 767 MB），每台虚拟机还会各自安装编译器并编译，需要等几分钟。

每台虚拟机默认 2 核、1536 MB 内存：

| 场景 | 虚拟机数 | 内存约 |
|---|---|---|
| 单机跑测试 | 1 | 1.5 GB |
| 3 节点集群 | 4 | 6 GB |
| 5 节点集群 | 6 | 9 GB |
| 10 节点集群 | 11 | 16.5 GB |

## 1. 在 Linux 上跑测试

启动并编译：

```bash
vagrant up test
```

运行全部测试：

```bash
vagrant ssh test -c "make -C /vagrant test"
```

跑完后关掉，腾出内存：

```bash
vagrant halt test
```

## 2. 启动三节点集群

```bash
vagrant up exchange alpha bravo charlie
```

| 虚拟机 | IP | 运行什么 | 端口 |
|---|---|---|---|
| `exchange` | 192.168.56.10 | 模拟交易所 | 27101 |
| `alpha` | 192.168.56.11 | OMS 节点 | 客户端 27111，Raft 27211 |
| `bravo` | 192.168.56.12 | OMS 节点 | 同上 |
| `charlie` | 192.168.56.13 | OMS 节点 | 同上 |

每个进程是一个叫 `oms` 的系统服务，开机自动启动，崩溃后自动重启。

查看虚拟机状态：

```bash
vagrant status
```

进入 `exchange` 虚拟机，后面的 OMS 命令都在这里执行：

```bash
vagrant ssh exchange
```

在虚拟机里定义几个简写：

```bash
oms=/vagrant/build/oms
exchange=192.168.56.10:27101
show() { for ip in 11 12 13; do printf '.%s  ' "$ip"; timeout 2 $oms rpc 192.168.56.$ip:27111 STATUS || echo '(无响应)'; done; }
```

查看每个节点的角色：

```bash
show
```

输出格式是 `OK RAFT 角色 任期 leader名 已提交位置 日志末尾`。找到角色为 `LEADER` 的节点，把它的地址存起来（下面假设是 alpha）：

```bash
leader=192.168.56.11:27111
```

## 3. 演示：下单和部分成交

以下命令在 `exchange` 虚拟机里执行。

```bash
$oms rpc "$leader" READY                                        # 预期: OK READY
$oms rpc "$leader" SUBMIT demo-new ordinary 10 ES BUY 100       # 预期: OK ordinary OPEN 0 10 1
$oms rpc "$exchange" FILL demo-fill ordinary 4
$oms rpc "$leader" RECONCILE
$oms rpc "$leader" GET ordinary                                 # 预期: OK ordinary PARTIAL 4 10 2
$oms rpc "$leader" RISK ES                                      # 预期: OK RISK ES 4 6 0 10
```

下了 10 手买单，交易所成交 4 手。最后一行表示：净成交 4，挂单买量 6，挂单卖量 0，占用风险额度 10。

## 4. 演示：leader 宕机后恢复

让交易所收下下一张订单，但不回复。在 `exchange` 虚拟机里执行：

```bash
$oms rpc "$exchange" DROP_NEXT SUBMIT
$oms rpc "$leader" SUBMIT demo-loss orphan 10 NQ BUY 100        # 预期: ERR UNAVAILABLE
$oms rpc "$exchange" GET orphan                                 # 预期: OK orphan OPEN 0 10 1
```

**另开一个 Mac 终端**，强制关掉 leader 虚拟机，模拟机器宕机（换成实际的 leader 名字）：

```bash
vagrant halt -f alpha
```

回到 `exchange` 虚拟机，让订单在交易所成交 4 手，然后找新 leader。已关机的节点会在 2 秒后显示 `(无响应)`。

```bash
$oms rpc "$exchange" FILL demo-orphan-fill orphan 4
show
```

把任期更大的那个 `LEADER` 存起来（下面假设是 bravo）：

```bash
replacement=192.168.56.12:27111
```

检查新 leader 是否找回了订单：

```bash
$oms rpc "$replacement" READY                                   # 预期: OK READY
$oms rpc "$replacement" GET orphan                              # 预期: OK orphan PARTIAL 4 10 2
$oms rpc "$replacement" RISK NQ                                 # 预期: OK RISK NQ 4 6 0 10
$oms rpc "$replacement" SUBMIT demo-resume fresh 1 NQ SELL 100  # 预期: OK fresh OPEN 0 1 1
```

在 Mac 终端把宕机的虚拟机开回来：

```bash
vagrant up alpha
```

回到 `exchange` 虚拟机，等它追上日志。可能要重试几次。

```bash
$oms rpc 192.168.56.11:27111 INSPECT orphan                     # 预期: OK orphan PARTIAL 4 10 2
```

## 5. 进阶：网络分区

这一节让 leader 和另外两个节点断开，但仍能连到交易所。

先在 `exchange` 虚拟机里用 `show` 找到当前 leader，存为 `old`，并让它完成一次就绪检查。下面假设是 bravo，**请按实际结果修改**：

```bash
show
```

```bash
old=192.168.56.12:27111
$oms rpc "$old" READY                                           # 预期: OK READY
```

在 Mac 终端断开它和另外两个节点。如果 leader 不是 bravo，要改掉虚拟机名，两个 IP 换成另外两个节点的：

```bash
vagrant ssh bravo -c "sudo iptables -I INPUT -s 192.168.56.11 -j DROP; sudo iptables -I INPUT -s 192.168.56.13 -j DROP"
```

等几秒，回到 `exchange` 虚拟机查看。另外两个节点会选出任期更大的新 leader，旧 leader 仍然显示 `LEADER`，但任期较小：

```bash
show
```

把新 leader 存为 `new`。下面假设是 alpha，**请按实际结果修改**；填错会返回 `ERR NOT_LEADER 节点名`：

```bash
new=192.168.56.11:27111
```

旧 leader 得不到多数确认，读写都会失败，订单也不会发到交易所。新 leader 正常工作。

```bash
$oms rpc "$old" GET ordinary                                    # 预期: ERR RAFT_NO_QUORUM
$oms rpc "$old" SUBMIT demo-isolated isolated 1 NQ BUY 100      # 预期: ERR RAFT_NO_QUORUM
$oms rpc "$exchange" GET isolated                               # 预期: ERR UNKNOWN_ORDER
$oms rpc "$new" READY                                           # 预期: OK READY
$oms rpc "$new" SUBMIT demo-quorum quorum 1 NQ BUY 100          # 预期: OK quorum OPEN 0 1 1
```

在 Mac 终端恢复网络（会清空该虚拟机上所有 INPUT 规则，新建的虚拟机默认没有规则）：

```bash
vagrant ssh bravo -c "sudo iptables -F INPUT"
```

回到 `exchange` 虚拟机。旧 leader 会变回 `FOLLOWER`，补上新订单，并且没有保留分区期间被拒绝的那一单：

```bash
show
$oms rpc "$old" INSPECT quorum                                  # 预期: OK quorum OPEN 0 1 1
$oms rpc "$old" INSPECT isolated                                # 预期: ERR UNKNOWN_ORDER
```

## 6. 改了代码之后

把新代码复制进虚拟机：

```bash
vagrant rsync exchange alpha bravo charlie
```

重新编译并重启服务：

```bash
vagrant provision exchange alpha bravo charlie
```

## 7. 重新演示，或更换节点数

订单号和请求 ID 会保存在 WAL 里。想从头演示，先删掉集群再重建。**交易所和节点要一起删**：只删节点的话，交易所还记着旧任期，会拒绝新集群的请求。

```bash
vagrant destroy -f exchange alpha bravo charlie
```

换成 5 节点时，先按上面删掉旧集群，然后在同一个终端里设置节点数。之后的每条 `vagrant` 命令都要带着这个值。

```bash
export OMS_NODES=5
```

```bash
vagrant up exchange alpha bravo charlie delta echo
```

`delta` 和 `echo` 的 IP 是 .14 和 .15。`show` 里的 `for ip in 11 12 13` 要改成 `11 12 13 14 15`。节点名依次是 alpha、bravo、charlie、delta、echo、foxtrot、golf、hotel、india、juliett，最多 10 个。

## 8. 停止和删除

关机，保留数据：

```bash
vagrant halt
```

删除虚拟机和里面的数据：

```bash
vagrant destroy -f
```

如果设过 `OMS_NODES`，删除时要保持同一个值，否则多出来的节点不会被删掉。

## 可调参数

| 环境变量 | 含义 | 默认值 |
|---|---|---|
| `OMS_NODES` | OMS 节点数，3 到 10 | 3 |
| `OMS_MEMORY` | 每台虚拟机内存（MB） | 1536 |
| `OMS_BOX` | 系统镜像 | `bento/ubuntu-24.04` |

## 出问题时

查看服务是否在运行：

```bash
vagrant ssh alpha -c "systemctl status oms --no-pager"
```

查看服务日志：

```bash
vagrant ssh alpha -c "journalctl -u oms -n 50 --no-pager"
```

| 现象 | 可以尝试 |
|---|---|
| 复制文件（rsync）那一步失败 | 实测 macOS 自带的 rsync 可以用；如果你的版本不行，用 `brew install rsync` 装一个新版 |
| 内存不够 | 减少节点数，或设置 `export OMS_MEMORY=1024` |
| 想用 Parallels | 先 `vagrant plugin install vagrant-parallels`，启动时加 `--provider=parallels`；需要 Pro 或 Business 版 |
