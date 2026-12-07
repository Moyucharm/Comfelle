package manager

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"

	"comfelle/internal/auth"
	"comfelle/internal/colab"
)

func (m *Manager) isCurrentOp(opID uint64) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.opSeq == opID
}

// Reconcile 在服务启动时执行一次对账：仅认领本系统记录过 Endpoint 的存活会话，绝不触碰非本系统创建的实例。
func (m *Manager) Reconcile(ctx context.Context) {
	m.mu.RLock()
	startSeq := m.opSeq
	idle := m.state == StateStopped
	m.mu.RUnlock()
	if !idle {
		return
	}

	persisted := m.store.Snapshot()
	if persisted.Endpoint == "" {
		m.appendLog("[INIT] 本系统当前无托管中的历史实例。")
		return
	}

	m.appendLog(fmt.Sprintf("[INIT] 正在检查本系统托管实例 (%s) 是否仍在云端存活...", persisted.Endpoint))
	assignments, err := m.api.ListAssignments(ctx)
	if err != nil {
		if authErr, ok := colab.AsAuthError(err); ok {
			m.appendLog("[AUTH] 检查云端会话失败: " + authErr.Error())
			return
		}
		m.appendLog("[INIT] 检查云端会话失败（不影响后续手动启动）: " + err.Error())
		return
	}

	var picked *colab.Assignment
	for i := range assignments {
		if assignments[i].Endpoint == persisted.Endpoint {
			picked = &assignments[i]
			break
		}
	}
	if picked == nil {
		m.mu.Lock()
		unchanged := m.opSeq == startSeq && m.state == StateStopped
		m.mu.Unlock()
		if !unchanged {
			return
		}
		m.appendLog("[INIT] 本系统上次记录的实例已释放，状态已重置（未触碰账号下其他实例）。")
		m.clearPersistedRuntime()
		return
	}

	m.appendLog(fmt.Sprintf("[INIT] 发现存活会话 (%s / %s)，尝试零中断热接管...", picked.Endpoint, picked.Accelerator))
	pw, err := auth.RandomHex(24)
	if err != nil {
		m.appendLog("[INIT] 生成临时密码失败: " + err.Error())
		return
	}

	rt := colab.NewRuntimeClient(picked.RuntimeProxyInfo.URL, picked.RuntimeProxyInfo.Token, persisted.KernelID, persisted.SessionID)
	res, err := rt.Execute(ctx, colab.BuildRotateAuthAndGetURLCode(pw), colab.ExecuteOptions{
		IdleTimeout: 90 * time.Second,
	})
	if err != nil {
		m.appendLog("[INIT] 热接管探测失败（可点接管并继续重新挂载）: " + err.Error())
		return
	}

	rawURL := extractTunnelURL(res.Stdout)
	if rawURL == "" {
		m.mu.Lock()
		if m.opSeq != startSeq || m.state != StateStopped {
			m.mu.Unlock()
			return
		}
		m.endpoint = picked.Endpoint
		m.gpu = normalizeAccel(picked.Accelerator)
		m.proxyURL = picked.RuntimeProxyInfo.URL
		m.proxyToken = picked.RuntimeProxyInfo.Token
		m.proxyTokenExp = time.Now().Add(time.Duration(picked.RuntimeProxyInfo.TokenExpiresInSeconds) * time.Second)
		m.kernelID = rt.KernelID
		m.sessionID = rt.SessionID
		m.mu.Unlock()
		m.appendLog("[INIT] 发现活跃 VM 但 ComfyUI 尚未启动，请在面板点击「接管并继续」复用该实例。")
		return
	}

	parsed, err := url.Parse(rawURL)
	if err != nil {
		m.appendLog("[INIT] 解析隧道地址失败: " + err.Error())
		return
	}

	healthy := m.probeTunnel(ctx, parsed, pw)
	now := time.Now()
	started := now
	if persisted.StartedAt != nil && !persisted.StartedAt.IsZero() {
		started = *persisted.StartedAt
	}
	m.mu.Lock()
	if m.opSeq != startSeq || m.state != StateStopped {
		m.mu.Unlock()
		return
	}
	m.state = StateRunning
	m.gpu = normalizeAccel(picked.Accelerator)
	m.endpoint = picked.Endpoint
	m.proxyURL = picked.RuntimeProxyInfo.URL
	m.proxyToken = picked.RuntimeProxyInfo.Token
	m.proxyTokenExp = now.Add(time.Duration(picked.RuntimeProxyInfo.TokenExpiresInSeconds) * time.Second)
	m.kernelID = rt.KernelID
	m.sessionID = rt.SessionID
	m.tunnelURL = parsed
	m.comfyPassword = pw
	m.startedAt = &started
	m.lastHeartbeatAt = &now
	m.tunnelHealthy = healthy
	m.errorMessage = ""
	m.clearProgressLocked()
	m.mu.Unlock()

	_ = m.store.Update(func(st *PersistedState) {
		st.Endpoint = picked.Endpoint
		st.KernelID = rt.KernelID
		st.SessionID = rt.SessionID
		st.Accelerator = normalizeAccel(picked.Accelerator)
		if st.StartedAt == nil || st.StartedAt.IsZero() {
			st.StartedAt = &started
		}
	})

	m.startKeepalive()
	m.appendLog("[INIT] 热接管成功！已轮换上游认证并恢复反向代理与保活守护。")
}

// unassignVerified 调用 Colab Unassign 接口；若接口报错（例如目标已提前释放返回 HTTP 404），
// 则通过 ListAssignments 向云端权威核验实例是否确实已不存在，避免误报失败或盲目吞掉错误。
func (m *Manager) unassignVerified(ctx context.Context, endpoint string) (bool, error) {
	err := m.api.Unassign(ctx, endpoint)
	if err == nil {
		return false, nil
	}
	if errors.Is(err, context.Canceled) || ctx.Err() != nil {
		return false, err
	}
	list, listErr := m.api.ListAssignments(ctx)
	if listErr == nil {
		for _, a := range list {
			if a.Endpoint == endpoint {
				return false, err
			}
		}
		return true, nil
	}
	return false, err
}

func (m *Manager) runStartFlow(ctx context.Context, opID uint64, gpu string, highMem bool) {
	var allocatedEndpoint string
	var activeRT *colab.RuntimeClient

	fail := func(msg string, err error) {
		if errors.Is(err, context.Canceled) || !m.isCurrentOp(opID) {
			return
		}
		full := msg
		if err != nil {
			full = msg + ": " + err.Error()
		}
		m.appendLog("[ERROR] " + full)

		// 启动/挂载/部署失败时自动释放已分配的 Colab 实例，防止后台持续计费。
		released := true
		if allocatedEndpoint != "" {
			m.appendLog(fmt.Sprintf("[CLEANUP] 启动失败，正在自动释放 Colab 实例 %s 停止计费...", allocatedEndpoint))
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 30*time.Second)
			if activeRT != nil {
				_ = activeRT.ShutdownKernel(cleanCtx)
			}
			if alreadyGone, uErr := m.unassignVerified(cleanCtx, allocatedEndpoint); uErr != nil {
				released = false
				m.appendLog("[CLEANUP] 自动释放失败，请点击面板「释放残留实例」重试: " + uErr.Error())
			} else if alreadyGone {
				m.appendLog("[CLEANUP] 云端核验确认 Colab 实例已释放，停止计费。")
			} else {
				m.appendLog("[CLEANUP] 已自动释放 Colab 实例，停止计费。")
			}
			cleanCancel()
			m.invalidateCCUCache()
		}

		m.mu.Lock()
		if m.opSeq != opID || m.state == StateStopping || m.state == StateStopped {
			m.mu.Unlock()
			return
		}
		m.stopKeepaliveLocked()
		m.state = StateError
		m.errorMessage = full
		m.driveAuthURL = ""
		m.tunnelURL = nil
		m.comfyPassword = ""
		m.tunnelHealthy = false
		m.clearProgressLocked()
		if released {
			m.endpoint = ""
			m.proxyURL = ""
			m.proxyToken = ""
			m.proxyTokenExp = time.Time{}
			m.kernelID = ""
			m.sessionID = ""
			m.startedAt = nil
		}
		m.mu.Unlock()

		if released {
			_ = m.store.Update(func(st *PersistedState) {
				if st.Endpoint == allocatedEndpoint {
					st.Endpoint = ""
					st.KernelID = ""
					st.SessionID = ""
					st.StartedAt = nil
				}
			})
		}
	}

	m.setProgress(12, "分配或复用 Colab 实例", fmt.Sprintf("正在申请规格 %s", gpu))
	m.appendLog(fmt.Sprintf("[1/4] 检查或分配本系统专属 Colab 实例（规格: %s）...", gpu))
	var assigned *colab.Assignment

	// 严格隔离：仅当本地记录了本系统托管的 Endpoint 且它仍在云端存活时才复用，绝不劫持账号下其他训练/研究实例。
	persisted := m.store.Snapshot()
	if persisted.Endpoint != "" {
		list, err := m.api.ListAssignments(ctx)
		if err == nil {
			for i := range list {
				if list[i].Endpoint == persisted.Endpoint {
					cp := list[i]
					assigned = &cp
					m.appendLog(fmt.Sprintf("[1/4] 复用本系统已托管的 Colab 实例: %s (%s)", assigned.Endpoint, normalizeAccel(assigned.Accelerator)))
					break
				}
			}
		} else if authErr, ok := colab.AsAuthError(err); ok {
			fail("分配 Colab 实例失败", authErr)
			return
		}
	}
	if assigned == nil {
		nbh, err := uuid.Parse(persisted.NotebookHash)
		if err != nil {
			nbh = uuid.New()
		}
		assigned, err = m.grabInstance(ctx, opID, nbh, gpu, highMem)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return
			}
			if errors.Is(err, context.DeadlineExceeded) {
				fail("申请 Colab 实例超时：未能及时收到 Colab 的分配结果。请检查网络，并先确认 Colab 中是否已有活跃实例，再重试。", nil)
			} else {
				fail("分配 Colab 实例失败", err)
			}
			return
		}
	}

	allocAt := time.Now()
	m.mu.Lock()
	if m.opSeq != opID || ctx.Err() != nil {
		// 分配途中用户已点击关机（当时 Stop 未能读到该新 Endpoint）或网关退出：立即释放新分配的实例，杜绝孤儿 VM 扣费。
		shouldRelease := assigned.Endpoint != persisted.Endpoint
		m.mu.Unlock()
		if shouldRelease {
			m.appendLog(fmt.Sprintf("[CLEANUP] 启动已取消，正在自动释放刚分配的 Colab 实例 %s 停止计费...", assigned.Endpoint))
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 30*time.Second)
			_, _ = m.unassignVerified(cleanCtx, assigned.Endpoint)
			cleanCancel()
			m.invalidateCCUCache()
		}
		return
	}
	allocatedEndpoint = assigned.Endpoint
	m.endpoint = assigned.Endpoint
	m.gpu = normalizeAccel(assigned.Accelerator)
	m.proxyURL = assigned.RuntimeProxyInfo.URL
	m.proxyToken = assigned.RuntimeProxyInfo.Token
	m.proxyTokenExp = allocAt.Add(time.Duration(assigned.RuntimeProxyInfo.TokenExpiresInSeconds) * time.Second)
	m.mu.Unlock()

	var instanceStarted time.Time
	_ = m.store.Update(func(st *PersistedState) {
		if st.Endpoint != assigned.Endpoint || st.StartedAt == nil || st.StartedAt.IsZero() {
			st.StartedAt = &allocAt
		}
		instanceStarted = *st.StartedAt
		st.Endpoint = assigned.Endpoint
		st.Accelerator = normalizeAccel(assigned.Accelerator)
	})

	m.mu.Lock()
	if m.opSeq == opID {
		m.startedAt = &instanceStarted
	}
	m.mu.Unlock()

	m.setProgress(18, "连接远端 Jupyter 内核", assigned.Endpoint)
	rt := colab.NewRuntimeClient(assigned.RuntimeProxyInfo.URL, assigned.RuntimeProxyInfo.Token, m.store.Snapshot().KernelID, m.store.Snapshot().SessionID)
	activeRT = rt
	if _, err := rt.EnsureKernel(ctx); err != nil {
		fail("连接远端 Jupyter Kernel 失败", err)
		return
	}

	m.mu.Lock()
	m.kernelID = rt.KernelID
	m.sessionID = rt.SessionID
	m.mu.Unlock()
	_ = m.store.Update(func(st *PersistedState) {
		st.Endpoint = assigned.Endpoint
		st.KernelID = rt.KernelID
		st.SessionID = rt.SessionID
		st.Accelerator = normalizeAccel(assigned.Accelerator)
	})

	// 第 2~3 步：挂载持久化存储并部署 ComfyUI。
	// rclone 模式下直接合并为单次远端执行（跳过前置 CheckDriveMountCode 与重复 apt-get，在远端按 DAG 并发挂载/拉包/拉起隧道）；
	// 未配置 rclone 时仍保留原有的交互式 Google Drive 挂载流程。
	var (
		rcloneConfText string
		rcloneRemote   string
	)
	if rcloneCfgPath := strings.TrimSpace(m.cfg.Colab.RcloneConfig); rcloneCfgPath != "" {
		confText, remote, err := loadRcloneConfig(rcloneCfgPath, m.cfg.Colab.RcloneRemote)
		if err != nil {
			fail("rclone 挂载持久化存储失败", err)
			return
		}
		rcloneConfText = confText
		rcloneRemote = remote
		m.appendLog(fmt.Sprintf("[2/4] rclone 模式已就绪（%s），将与部署流程合并为单次并发执行。", remote))
	} else {
		m.setProgress(24, "检查并挂载持久化存储", "检查当前挂载状态")
		m.appendLog("[2/4] 检查持久化存储挂载状态...")
		chk, err := rt.Execute(ctx, colab.CheckDriveMountCode, colab.ExecuteOptions{IdleTimeout: 30 * time.Second})
		if err != nil {
			fail("检查存储挂载失败", err)
			return
		}
		if strings.TrimSpace(chk.Stdout) == "DRIVE_IS_MOUNTED" {
			m.appendLog("[2/4] 持久化存储已处于挂载状态，无需重复挂载。")
		} else {
			if err := m.mountDriveWithHook(ctx, rt, assigned.Endpoint); err != nil {
				fail("挂载 Google Drive 失败", err)
				return
			}
			m.appendLog("[2/4] Google Drive 挂载完成！")
		}
	}

	// 动态生成本次会话专属的随机 Basic Auth 密码，并执行远端部署
	m.mu.Lock()
	m.state = StateDeploying
	m.driveAuthURL = ""
	m.mu.Unlock()
	if rcloneConfText != "" {
		m.setProgress(28, "并发挂载存储与部署 ComfyUI", rcloneRemote)
		m.appendLog("[3/4] 正在单次并发执行 rclone 挂载、快照恢复、依赖复用与加密隧道预热...")
	} else {
		m.setProgress(34, "部署 ComfyUI 与加密隧道", "正在准备远端脚本")
		m.appendLog("[3/4] 正在并发部署 ComfyUI、配置鉴权并拉起加密隧道...")
	}

	pw, err := auth.RandomHex(24)
	if err != nil {
		fail("生成上游临时密码失败", err)
		return
	}

	deployCode := colab.BuildDeployCodeWithRclone(pw, m.cfg.Colab.HFToken, m.cfg.Colab.CivitaiToken, rcloneConfText, rcloneRemote)
	depRes, err := rt.Execute(ctx, deployCode, colab.ExecuteOptions{
		IdleTimeout: 15 * time.Minute,
		OnOutput:    m.appendStreamOutput,
	})
	if err != nil {
		fail("部署 ComfyUI 失败", err)
		return
	}

	var initialURL *url.URL
	if rawURL := extractTunnelURL(depRes.Stdout); rawURL != "" {
		if u, parseErr := url.Parse(rawURL); parseErr == nil {
			initialURL = u
		}
	}

	// 第 4 步：带 Basic Auth 探测隧道连通性；若首条 Quick Tunnel 异常则自动重建 cloudflared 更换新地址多轮重试
	m.setProgress(96, "验证加密隧道连通性", "探测 ComfyUI 就绪接口")
	m.appendLog("[4/4] 正在通过自动鉴权验证隧道连通性...")
	parsedURL, err := m.verifyStartupTunnel(ctx, rt, initialURL, pw)
	if err != nil {
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return
		}
		fail(err.Error(), nil)
		return
	}

	now := time.Now()
	started := now
	if cur := m.store.Snapshot().StartedAt; cur != nil && !cur.IsZero() {
		started = *cur
	}
	m.mu.Lock()
	if m.opSeq != opID || ctx.Err() != nil {
		m.mu.Unlock()
		return
	}
	m.state = StateRunning
	m.tunnelURL = parsedURL
	m.comfyPassword = pw
	m.startedAt = &started
	m.lastHeartbeatAt = &now
	m.tunnelHealthy = true
	m.errorMessage = ""
	m.clearProgressLocked()
	m.mu.Unlock()

	m.invalidateCCUCache()
	m.startKeepalive()
	m.appendLog("[READY] ComfyUI 实例已就绪！自动反代、上游自动鉴权与保活守护均已生效。")
}

func (m *Manager) verifyStartupTunnel(ctx context.Context, rt *colab.RuntimeClient, initialURL *url.URL, pw string) (*url.URL, error) {
	rounds := m.tunnelVerifyRounds
	if rounds <= 0 {
		rounds = defaultTunnelVerifyRounds
	}
	attempts := m.tunnelProbeAttempts
	if attempts <= 0 {
		attempts = defaultTunnelProbeAttempts
	}
	interval := m.tunnelProbeInterval
	if interval <= 0 {
		interval = defaultTunnelProbeInterval
	}

	lastReason := "未捕获到 Cloudflare Tunnel 地址"
	for round := 1; round <= rounds; round++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		curURL := initialURL
		if round > 1 || curURL == nil {
			m.setProgress(96, "重建加密隧道重试", fmt.Sprintf("第 %d/%d 轮重建 cloudflared", round, rounds))
			res, err := rt.Execute(ctx, colab.RestartTunnelCode, colab.ExecuteOptions{
				IdleTimeout: 95 * time.Second,
				OnOutput:    m.appendStreamOutput,
			})
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if err != nil {
				lastReason = "重建隧道失败: " + redactTunnelURL(err.Error())
				m.appendLog(fmt.Sprintf("[4/4] 第 %d/%d 轮重建 cloudflared 异常: %s", round, rounds, redactTunnelURL(err.Error())))
				if round < rounds {
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-time.After(interval):
					}
				}
				continue
			}
			newRaw := extractTunnelURL(res.Stdout)
			parsed, parseErr := url.Parse(newRaw)
			if newRaw == "" || parseErr != nil {
				lastReason = "重建隧道未返回有效的 Cloudflare 地址"
				m.appendLog(fmt.Sprintf("[4/4] 第 %d/%d 轮重建未捕获到有效的 Cloudflare Tunnel 地址", round, rounds))
				if round < rounds {
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-time.After(interval):
					}
				}
				continue
			}
			curURL = parsed
		}

		m.setProgress(96, "验证加密隧道连通性", fmt.Sprintf("第 %d/%d 轮探测 ComfyUI 就绪接口", round, rounds))
		for i := 0; i < attempts; i++ {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			probeErr := m.probeTunnelDetail(ctx, curURL, pw)
			if probeErr == nil {
				if round > 1 {
					m.appendLog(fmt.Sprintf("[4/4] 第 %d/%d 轮更换隧道后验证连通成功！", round, rounds))
				}
				return curURL, nil
			}
			lastReason = probeErr.Error()
			if i < attempts-1 {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(interval):
				}
			}
		}

		m.probe.CloseIdleConnections()
		if round < rounds {
			m.appendLog(fmt.Sprintf("[4/4] 第 %d/%d 轮隧道连续探测未通过（最后原因: %s），正在自动重建 cloudflared 更换新隧道重试...", round, rounds, lastReason))
		}
	}

	return nil, fmt.Errorf("连续 %d 轮创建/重建隧道探测 /system_stats 均未返回 200（最后原因: %s），请检查本机网络或部署日志", rounds, lastReason)
}

func (m *Manager) effectiveGrabPolicy() grabPolicy {
	def := defaultGrabPolicy()
	p := m.grab
	if p.maxDuration <= 0 {
		p.maxDuration = def.maxDuration
	}
	if p.attemptTimeout <= 0 {
		p.attemptTimeout = def.attemptTimeout
	}
	if p.slowThreshold <= 0 {
		p.slowThreshold = def.slowThreshold
	}
	if p.queueReentryMin <= 0 {
		p.queueReentryMin = def.queueReentryMin
	}
	if p.queueReentryMax < p.queueReentryMin {
		p.queueReentryMax = max(p.queueReentryMin, def.queueReentryMax)
	}
	if p.burstAttempts <= 0 {
		p.burstAttempts = def.burstAttempts
	}
	if p.burstMin <= 0 {
		p.burstMin = def.burstMin
	}
	if p.burstMax < p.burstMin {
		p.burstMax = max(p.burstMin, def.burstMax)
	}
	if p.cruiseMin <= 0 {
		p.cruiseMin = def.cruiseMin
	}
	if p.cruiseMax < p.cruiseMin {
		p.cruiseMax = max(p.cruiseMin, def.cruiseMax)
	}
	if p.rateLimitMin <= 0 {
		p.rateLimitMin = def.rateLimitMin
	}
	if p.rateLimitMax < p.rateLimitMin {
		p.rateLimitMax = max(p.rateLimitMin, def.rateLimitMax)
	}
	if p.maxTimeouts <= 0 {
		p.maxTimeouts = def.maxTimeouts
	}
	return p
}

// grabInstance 按实测安全频率持续抢占 Colab VM：
//   - 云端排队超时返回（耗时 >= slowThreshold，典型 ~30.3s 503）：仅隔 1.5~3s 随机抖动秒重入队列；
//   - 秒拒返回（耗时 < slowThreshold，典型 412/瞬时 503）：前 6 次 4~6s 冲刺，之后转 8~12s 抖动巡航防反滥用封禁；
//   - 遇 HTTP 429：优先遵守 Retry-After，否则退避 15~25s 并自动微调后续巡航间距；
//   - 单次请求使用独立超时完成原子交互，确保抢到瞬间用户点停止也能拿到 Endpoint 兜底释放零孤儿扣费。
func (m *Manager) grabInstance(ctx context.Context, opID uint64, nbh uuid.UUID, gpu string, highMem bool) (*colab.Assignment, error) {
	pol := m.effectiveGrabPolicy()
	started := time.Now()
	deadline := started.Add(pol.maxDuration)

	var (
		consecutiveFastRejects int
		consecutiveTimeouts    int
		extraCruise            time.Duration
		warnedActiveVMs        bool
	)

	for attempt := 1; ; attempt++ {
		if !m.isCurrentOp(opID) || ctx.Err() != nil {
			return nil, context.Canceled
		}

		if attempt == 1 {
			m.setProgress(12, "分配或抢占 Colab 实例", fmt.Sprintf("正在发起第 1 次 %s 分配请求...", gpu))
		} else {
			m.setProgress(14, fmt.Sprintf("正在高频抢占 %s 实例", gpu),
				fmt.Sprintf("正在执行第 %d 次抢占请求（累计已抢 %s）...", attempt, fmtShortDuration(time.Since(started))))
		}

		attemptStart := time.Now()
		assignCtx, assignCancel := context.WithTimeout(context.Background(), pol.attemptTimeout)
		assigned, err := m.api.Assign(assignCtx, nbh, gpu, highMem)
		assignCancel()
		attemptDur := time.Since(attemptStart)

		if err == nil {
			if m.isCurrentOp(opID) && ctx.Err() == nil {
				if attempt == 1 {
					m.appendLog(fmt.Sprintf("[1/4] 一次命中！新实例已就绪: %s (%s，耗时 %.1fs)",
						assigned.Endpoint, normalizeAccel(assigned.Accelerator), attemptDur.Seconds()))
				} else {
					m.appendLog(fmt.Sprintf("[1/4] 抢卡成功！第 %d 次尝试锁定实例: %s (%s，当次 %.1fs / 累计 %s)",
						attempt, assigned.Endpoint, normalizeAccel(assigned.Accelerator), attemptDur.Seconds(), fmtShortDuration(time.Since(started))))
				}
			}
			return assigned, nil
		}

		if !m.isCurrentOp(opID) || ctx.Err() != nil {
			return nil, context.Canceled
		}

		if authErr, ok := colab.AsAuthError(err); ok {
			return nil, authErr
		}

		var apiErr *colab.APIError
		hasAPIErr := errors.As(err, &apiErr)
		if hasAPIErr {
			switch apiErr.StatusCode {
			case http.StatusUnauthorized, http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound:
				return nil, err
			}
		}

		oauthTransientStatus := colab.OAuthTransientStatus(err)
		isRateLimited := (hasAPIErr && apiErr.StatusCode == http.StatusTooManyRequests) || oauthTransientStatus == http.StatusTooManyRequests

		var (
			wait        time.Duration
			reasonLabel string
			modeLabel   string
		)

		switch {
		case errors.Is(err, context.DeadlineExceeded):
			consecutiveTimeouts++
			if consecutiveTimeouts >= pol.maxTimeouts {
				return nil, context.DeadlineExceeded
			}
			wait = randDurationBetween(pol.queueReentryMin, pol.queueReentryMax)
			reasonLabel = fmt.Sprintf("请求超时未收到响应（连续超时 %d/%d）", consecutiveTimeouts, pol.maxTimeouts)
			modeLabel = "超时快速重试"

		case isRateLimited:
			consecutiveTimeouts = 0
			consecutiveFastRejects++
			if hasAPIErr && apiErr.RetryAfter > 0 {
				base := clampDuration(apiErr.RetryAfter, 3*time.Second, 90*time.Second)
				wait = base + randDurationBetween(0, 2*time.Second)
			} else {
				wait = randDurationBetween(pol.rateLimitMin, pol.rateLimitMax)
			}
			extraCruise = min(extraCruise+3*time.Second, 10*time.Second)
			if oauthTransientStatus == http.StatusTooManyRequests {
				reasonLabel = "OAuth 令牌刷新过频 (HTTP 429)"
			} else {
				reasonLabel = "HTTP 429 请求过频"
			}
			modeLabel = "限流冷却保护"

		default:
			consecutiveTimeouts = 0
			switch {
			case hasAPIErr && apiErr.StatusCode == http.StatusPreconditionFailed:
				reasonLabel = "HTTP 412 池内暂无空闲卡"
				if !warnedActiveVMs {
					warnedActiveVMs = true
					if ccu := m.getCCUInfoCached(ctx); ccu != nil && ccu.AssignmentsCount > 0 {
						m.appendLog(fmt.Sprintf("[GRAB] 提示：检测到账号下另有 %d 个活跃 Colab 实例；若未达账号并发上限，将继续高频抢占 %s。",
							ccu.AssignmentsCount, gpu))
					}
				}
			case hasAPIErr:
				if attemptDur >= pol.slowThreshold {
					reasonLabel = fmt.Sprintf("HTTP %d 云端排队未分到卡", apiErr.StatusCode)
				} else {
					reasonLabel = fmt.Sprintf("HTTP %d 网关繁忙", apiErr.StatusCode)
				}
			case oauthTransientStatus > 0:
				reasonLabel = fmt.Sprintf("OAuth 令牌服务繁忙 (HTTP %d)", oauthTransientStatus)
			default:
				reasonLabel = "网络波动"
			}

			if attemptDur >= pol.slowThreshold {
				consecutiveFastRejects = 0
				wait = randDurationBetween(pol.queueReentryMin, pol.queueReentryMax)
				modeLabel = "队列秒重入"
			} else {
				consecutiveFastRejects++
				if consecutiveFastRejects <= pol.burstAttempts {
					wait = randDurationBetween(pol.burstMin+extraCruise/2, pol.burstMax+extraCruise/2)
					modeLabel = fmt.Sprintf("前段冲刺 %d/%d", consecutiveFastRejects, pol.burstAttempts)
				} else {
					wait = randDurationBetween(pol.cruiseMin+extraCruise, pol.cruiseMax+extraCruise)
					modeLabel = "防风控巡航"
				}
			}
		}

		totalElapsed := time.Since(started)
		if time.Now().After(deadline) || time.Now().Add(wait).After(deadline) {
			m.appendLog(fmt.Sprintf("[GRAB #%d] 暂未抢到 %s：%s（当次 %.1fs / 累计 %s）→ 已达单次最长抢占时限 (%s)，自动停止防风控。",
				attempt, gpu, reasonLabel, attemptDur.Seconds(), fmtShortDuration(totalElapsed), fmtShortDuration(pol.maxDuration)))
			return nil, fmt.Errorf("持续抢占 %s 已达 %s 上限（共尝试 %d 次，最后状态: %s），已自动停止以保护账号安全；可稍后再次点击启动继续抢卡",
				gpu, fmtShortDuration(pol.maxDuration), attempt, reasonLabel)
		}

		if isRateLimited {
			m.appendLog(fmt.Sprintf("[GRAB #%d] 触发限流保护：%s（当次 %.1fs / 累计 %s）→ %s，%.1fs 后发起第 %d 次尝试...",
				attempt, reasonLabel, attemptDur.Seconds(), fmtShortDuration(totalElapsed), modeLabel, wait.Seconds(), attempt+1))
		} else {
			m.appendLog(fmt.Sprintf("[GRAB #%d] 暂未抢到 %s：%s（当次 %.1fs / 累计 %s）→ %s，%.1fs 后发起第 %d 次尝试...",
				attempt, gpu, reasonLabel, attemptDur.Seconds(), fmtShortDuration(totalElapsed), modeLabel, wait.Seconds(), attempt+1))
		}
		m.setProgress(14, fmt.Sprintf("正在高频抢占 %s 实例", gpu),
			fmt.Sprintf("已试 %d 次（%s）| %s，%.1fs 后第 %d 次出击", attempt, reasonLabel, modeLabel, wait.Seconds(), attempt+1))

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, context.Canceled
		case <-timer.C:
		}
	}
}

func randDurationBetween(minD, maxD time.Duration) time.Duration {
	if maxD <= minD {
		return minD
	}
	return minD + rand.N(maxD-minD+1)
}

func clampDuration(d, minD, maxD time.Duration) time.Duration {
	if d < minD {
		return minD
	}
	if d > maxD {
		return maxD
	}
	return d
}

func fmtShortDuration(d time.Duration) string {
	sec := max(0, int(d.Round(time.Second)/time.Second))
	if sec < 60 {
		return fmt.Sprintf("%ds", sec)
	}
	m := sec / 60
	s := sec % 60
	return fmt.Sprintf("%dm%02ds", m, s)
}

func loadRcloneConfig(cfgPath, remote string) (string, string, error) {
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		return "", "", fmt.Errorf("读取 rclone 配置文件 %q 失败: %w", cfgPath, err)
	}
	confText := strings.TrimSpace(string(raw))
	if confText == "" {
		return "", "", fmt.Errorf("rclone 配置文件 %q 为空", cfgPath)
	}
	remote = strings.TrimRight(strings.TrimSpace(remote), "/")
	if remote == "" {
		remote = "gdrive:Colab/ComfyUI"
	}
	return confText + "\n", remote, nil
}

func (m *Manager) mountDriveWithHook(ctx context.Context, rt *colab.RuntimeClient, endpoint string) error {
	m.setProgress(26, "挂载 Google Drive", "发起 Colab 交互式挂载授权")
	m.appendLog("[2/4] 未配置 rclone，发起 Colab 交互式 Google Drive 挂载授权...")

	_, err := rt.Execute(ctx, colab.MountDriveCode, colab.ExecuteOptions{
		AllowStdin:  true,
		IdleTimeout: 10 * time.Minute,
		OnOutput:    m.appendStreamOutput,
		OnDriveAuthRequest: func(reqCtx context.Context, colabMsgID string) error {
			dryRes, err := m.api.PropagateDriveCredentials(reqCtx, endpoint, true)
			if err != nil {
				return err
			}
			if !dryRes.Success {
				if dryRes.UnauthorizedRedirectURI == "" {
					return errors.New("Colab 返回 Drive 未授权，但未提供授权链接")
				}
				m.appendLog("[AUTH] 需要确认 Google Drive 授权，请在控制台点击授权链接并在完成后点击「我已授权，继续」。")
				confirmCh := make(chan struct{}, 1)
				m.mu.Lock()
				m.state = StateWaitingDriveAuth
				m.driveAuthURL = dryRes.UnauthorizedRedirectURI
				m.driveAuthConfirmCh = confirmCh
				m.progressPct = 28
				m.progressStage = "等待确认 Google Drive 授权"
				m.progressDetail = "请在新窗口完成授权并点击继续"
				m.mu.Unlock()

				timer := time.NewTimer(10 * time.Minute)
				defer timer.Stop()
				select {
				case <-reqCtx.Done():
					return reqCtx.Err()
				case <-timer.C:
					return errors.New("等待 Google Drive 授权超时（10 分钟）")
				case <-confirmCh:
					m.appendLog("[AUTH] 收到用户授权确认，正在将 Drive 凭据传播到 Colab VM...")
				}

				m.mu.Lock()
				m.state = StateStarting
				m.driveAuthURL = ""
				m.driveAuthConfirmCh = nil
				m.progressPct = 30
				m.progressStage = "正在挂载 Google Drive"
				m.progressDetail = "等待远端挂载完成"
				m.mu.Unlock()
			}

			if _, err := m.api.PropagateDriveCredentials(reqCtx, endpoint, false); err != nil {
				return fmt.Errorf("传播 Drive 凭据到 VM 失败: %w", err)
			}
			return nil
		},
	})
	return err
}

func (m *Manager) runStopFlow(ctx context.Context, cancel context.CancelFunc, opID uint64, force bool, endpoint, pURL, pTok, kID, sID string) {
	defer cancel()

	// 严格只关闭本系统记录过的托管实例，绝不回退抓取账号下其他非本系统实例。
	if endpoint == "" {
		m.appendLog("[STOP] 本系统当前没有托管中的实例（不会触碰账号下其他非本系统实例）。")
		m.finishStoppedIfCurrent(opID)
		return
	}

	// 若缺少 proxyURL/proxyToken，按精确 endpoint 补查令牌；若云端已不存在则直接收尾。
	if !force && (pURL == "" || pTok == "") {
		if list, err := m.api.ListAssignments(ctx); err == nil {
			found := false
			for _, a := range list {
				if a.Endpoint == endpoint {
					pURL = a.RuntimeProxyInfo.URL
					pTok = a.RuntimeProxyInfo.Token
					found = true
					break
				}
			}
			if !found {
				m.appendLog(fmt.Sprintf("[STOP] 云端核验确认实例 %s 已不存在（可能已提前释放或被 Colab 回收）。", endpoint))
				if m.finishStoppedIfCurrent(opID) {
					m.invalidateCCUCache()
					m.appendLog("[STOP] Colab 实例已确认释放，状态已重置为已停止。")
				}
				return
			}
		}
	}

	if !force && pURL != "" && pTok != "" {
		m.setProgress(45, "停机前同步插件归档", "正在打包并上传 custom_nodes 与增量依赖快照")
		m.appendLog("[STOP] 停机前正在同步 custom_nodes 与增量依赖快照到持久化存储...")
		syncCtx, syncCancel := context.WithTimeout(ctx, 2*time.Minute)
		rt := colab.NewRuntimeClient(pURL, pTok, kID, sID)
		if _, err := rt.Execute(syncCtx, colab.BuildSyncPluginsCode(false), colab.ExecuteOptions{
			IdleTimeout: 60 * time.Second,
			OnOutput:    m.appendStreamOutput,
		}); err != nil {
			if !m.isCurrentOp(opID) {
				syncCancel()
				return
			}
			m.appendLog("[STOP] 插件同步警告（将继续关机以防扣费）: " + err.Error())
		}
		syncCancel()
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = rt.ShutdownKernel(shutCtx)
		shutCancel()
	}

	if !m.isCurrentOp(opID) {
		return
	}

	unassignCtx := ctx
	if unassignCtx.Err() != nil {
		var uCancel context.CancelFunc
		unassignCtx, uCancel = context.WithTimeout(context.Background(), 30*time.Second)
		defer uCancel()
	}

	m.setProgress(82, "释放 Colab 实例停止计费", endpoint)
	m.appendLog(fmt.Sprintf("[STOP] 正在释放 Colab 实例 %s 以停止计费...", endpoint))
	alreadyGone, err := m.unassignVerified(unassignCtx, endpoint)
	if !m.isCurrentOp(opID) {
		return
	}
	if err != nil {
		m.appendLog("[STOP] 释放实例接口返回错误: " + err.Error())
		m.mu.Lock()
		if m.opSeq == opID {
			m.state = StateError
			m.errorMessage = "释放实例失败，请点击强制关机重试: " + err.Error()
			m.clearProgressLocked()
		}
		m.mu.Unlock()
		return
	}

	if m.finishStoppedIfCurrent(opID) {
		m.invalidateCCUCache()
		if alreadyGone {
			m.appendLog(fmt.Sprintf("[STOP] 释放接口返回异常，但云端核验确认实例 %s 已释放，已停止计费。", endpoint))
		} else {
			m.appendLog("[STOP] Colab 实例已彻底关闭并释放资源，停止计费。")
		}
	}
}

func (m *Manager) finishStoppedIfRunning(ctx context.Context) bool {
	m.mu.Lock()
	if ctx.Err() != nil || m.state != StateRunning {
		m.mu.Unlock()
		return false
	}
	m.resetStoppedLocked()
	m.mu.Unlock()
	m.clearPersistedRuntime()
	return true
}

func (m *Manager) finishStoppedIfCurrent(opID uint64) bool {
	m.mu.Lock()
	if m.opSeq != opID {
		m.mu.Unlock()
		return false
	}
	m.resetStoppedLocked()
	m.opCancel = nil
	m.mu.Unlock()
	m.clearPersistedRuntime()
	return true
}

func (m *Manager) resetStoppedLocked() {
	m.stopKeepaliveLocked()
	m.state = StateStopped
	m.endpoint = ""
	m.proxyURL = ""
	m.proxyToken = ""
	m.proxyTokenExp = time.Time{}
	m.kernelID = ""
	m.sessionID = ""
	m.tunnelURL = nil
	m.comfyPassword = ""
	m.startedAt = nil
	m.lastHeartbeatAt = nil
	m.tunnelHealthy = false
	m.driveAuthURL = ""
	m.errorMessage = ""
	m.clearProgressLocked()
}

func (m *Manager) clearPersistedRuntime() {
	_ = m.store.Update(func(st *PersistedState) {
		st.Endpoint = ""
		st.KernelID = ""
		st.SessionID = ""
		st.StartedAt = nil
	})
}
