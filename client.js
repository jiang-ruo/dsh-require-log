window.__ModuleLoader__.load({
  id: 'dsh-require-log',
  factory(require) {
    const React = require('react')
    const h = React.createElement

    /**
     * 会话输入框旁的“请求日志”开关。
     * 用户决定当前会话是否记录；默认关闭，点击后立即反馈，保存失败则回滚。
     */
    function RequestLogSwitch(props) {
      const sessionId = props.sessionId
      const [enabled, setEnabled] = React.useState(false)
      const [loading, setLoading] = React.useState(true)
      const [error, setError] = React.useState(false)
      const mounted = React.useRef(true)
      // 用户点过之后，慢返回的初始读取不能覆盖用户选择。
      const touched = React.useRef(false)

      React.useEffect(() => () => {
        mounted.current = false
      }, [])

      // 打开会话时读取开关状态；读取失败按关闭处理，避免误记录。
      React.useEffect(() => {
        if (sessionId === undefined || sessionId === null) return
        let cancelled = false
        setLoading(true)
        fetch(`/dsh-require-log/state?sessionId=${encodeURIComponent(sessionId)}`, {
          credentials: 'same-origin',
        })
          .then(response => response.ok ? response.json() : Promise.reject(new Error(String(response.status))))
          .then(value => {
            if (!cancelled && mounted.current && !touched.current) {
              setEnabled(value.enabled === true)
            }
          })
          .catch(() => {
            if (!cancelled && mounted.current && !touched.current) setEnabled(false)
          })
          .finally(() => {
            if (!cancelled && mounted.current) setLoading(false)
          })
        return () => {
          cancelled = true
        }
      }, [sessionId])

      // 先本地切换让用户马上看到结果，再保存到 Host；失败时回滚并提示。
      const toggle = React.useCallback(() => {
        if (sessionId === undefined || sessionId === null) return
        touched.current = true
        const next = !enabled
        setEnabled(next)
        setError(false)
        setLoading(true)
        fetch(`/dsh-require-log/state?sessionId=${encodeURIComponent(sessionId)}`, {
          method: 'POST',
          credentials: 'same-origin',
          headers: {
            'content-type': 'application/json',
            'x-dsh-require-log': '1',
          },
          body: JSON.stringify({ enabled: next }),
        })
          .then(response => response.ok ? response.json() : Promise.reject(new Error(String(response.status))))
          .then(value => {
            if (mounted.current) setEnabled(value.enabled === true)
          })
          .catch(() => {
            if (mounted.current) {
              setEnabled(!next)
              setError(true)
            }
          })
          .finally(() => {
            if (mounted.current) setLoading(false)
          })
      }, [enabled, sessionId])

      if (sessionId === undefined || sessionId === null) return null

      // 开关紧邻权限管理，文案固定为“请求日志”。
      return h('span', {
        style: {
          display: 'inline-flex',
          alignItems: 'center',
          gap: 6,
          fontSize: 12,
          lineHeight: '16px',
          color: 'var(--dsw-alias-text-secondary, #6b7280)',
          whiteSpace: 'nowrap',
          userSelect: 'none',
          opacity: loading ? 0.75 : 1,
        },
      }, h('span', null, '请求日志'), h('button', {
        type: 'button',
        role: 'switch',
        'aria-checked': enabled,
        'aria-label': '请求日志',
        'aria-busy': loading,
        title: '请求日志：记录本会话每次模型调用',
        onClick: toggle,
        style: {
          position: 'relative',
          width: 28,
          height: 16,
          padding: 0,
          border: 'none',
          borderRadius: 999,
          background: enabled ? '#4D6BFE' : 'rgba(127,127,127,0.35)',
          cursor: 'pointer',
          transition: 'background-color 120ms ease',
          flex: '0 0 auto',
        },
      }, h('span', {
        style: {
          position: 'absolute',
          top: 2,
          left: enabled ? 14 : 2,
          width: 12,
          height: 12,
          borderRadius: '50%',
          background: '#fff',
          transition: 'left 120ms ease',
          boxShadow: '0 1px 2px rgba(0,0,0,0.2)',
        },
      })), error ? h('span', { style: { color: '#dc2626' } }, '保存失败') : null)
    }

    return {
      inject: ['slots'],
      apply(ctx) {
        // 注册到输入框左侧工具栏，位于权限管理旁边。
        ctx.slots.inject('conversation.input.left', () => ctx.slots.register({
          name: 'conversation.input.left',
          id: 'dsh-require-log:switch',
          order: 100,
          label: '请求日志',
        }, RequestLogSwitch))
      },
    }
  },
})
