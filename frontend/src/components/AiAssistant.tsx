import React, { useEffect, useRef, useState } from 'react';
import {
  AlertCircle,
  BookOpen,
  Bot,
  ChevronDown,
  Maximize2,
  Minimize2,
  Send,
  Sparkles,
  Square,
  Trash2,
  Wrench,
  X,
} from 'lucide-react';
import { api, ApiError } from '../api';
import type { AiChatMessage, AiCitation, AiStatusResponse, ClusterOverview } from '../types';

interface AiAssistantProps {
  overview: ClusterOverview | null;
  authRole: string;
}

const SUGGESTED_PROMPTS: string[] = [
  'Why is node-b currently the leader?',
  'Is the cluster safe to accept writes?',
  'Explain the latest partition event.',
  'What happens if the leader crashes?',
  'Why was my write rejected?',
  'Explain the current replication lag.',
];

const STORAGE_KEY = 'qv_ai_chat_history_v1';

/** Safe, lightweight Markdown & fenced code block renderer (no raw HTML injection). */
const MarkdownContent: React.FC<{ text: string }> = ({ text }) => {
  if (!text) return null;
  const segments = text.split(/(```[\s\S]*?```)/g);

  const renderInline = (line: string, keyPrefix: string) => {
    const parts = line.split(/(`[^`]+`|\*\*[^*]+\*\*)/g);
    return parts.map((part, idx) => {
      if (part.startsWith('`') && part.endsWith('`') && part.length >= 2) {
        return (
          <code
            key={`${keyPrefix}-${idx}`}
            className="px-1 py-0.5 rounded bg-slate-800/90 text-indigo-300 font-mono text-[11px]"
          >
            {part.slice(1, -1)}
          </code>
        );
      }
      if (part.startsWith('**') && part.endsWith('**') && part.length >= 4) {
        return (
          <strong key={`${keyPrefix}-${idx}`} className="font-semibold text-slate-100">
            {part.slice(2, -2)}
          </strong>
        );
      }
      return <React.Fragment key={`${keyPrefix}-${idx}`}>{part}</React.Fragment>;
    });
  };

  return (
    <div className="space-y-2 text-xs leading-relaxed text-slate-200">
      {segments.map((seg, sIdx) => {
        if (seg.startsWith('```') && seg.endsWith('```')) {
          const inner = seg.slice(3, -3).replace(/^[a-zA-Z0-9_-]+\n/, '');
          return (
            <pre
              key={`code-${sIdx}`}
              className="p-2.5 rounded-lg bg-[#060a13] border border-slate-800 font-mono text-[11px] text-slate-200 overflow-x-auto"
            >
              <code>{inner.trim()}</code>
            </pre>
          );
        }

        const lines = seg.split('\n');
        return (
          <div key={`txt-${sIdx}`} className="space-y-1">
            {lines.map((line, lIdx) => {
              const trimmed = line.trim();
              if (!trimmed) return <div key={`sp-${lIdx}`} className="h-1" />;
              if (trimmed.startsWith('### ')) {
                return (
                  <div key={`h3-${lIdx}`} className="font-semibold text-slate-100 pt-1">
                    {renderInline(trimmed.slice(4), `h3-${sIdx}-${lIdx}`)}
                  </div>
                );
              }
              if (trimmed.startsWith('## ')) {
                return (
                  <div key={`h2-${lIdx}`} className="font-semibold text-indigo-300 pt-1">
                    {renderInline(trimmed.slice(3), `h2-${sIdx}-${lIdx}`)}
                  </div>
                );
              }
              if (trimmed.startsWith('- ') || trimmed.startsWith('* ')) {
                return (
                  <div key={`li-${lIdx}`} className="flex gap-2 pl-1">
                    <span className="text-indigo-400">•</span>
                    <span className="flex-1">{renderInline(trimmed.slice(2), `li-${sIdx}-${lIdx}`)}</span>
                  </div>
                );
              }
              return (
                <p key={`p-${lIdx}`}>{renderInline(line, `p-${sIdx}-${lIdx}`)}</p>
              );
            })}
          </div>
        );
      })}
    </div>
  );
};

export const AiAssistant: React.FC<AiAssistantProps> = ({ overview, authRole }) => {
  const [open, setOpen] = useState(false);
  const [expanded, setExpanded] = useState(false);
  const [status, setStatus] = useState<AiStatusResponse | null>(null);
  const [statusError, setStatusError] = useState<string | null>(null);
  const [messages, setMessages] = useState<AiChatMessage[]>(() => {
    try {
      const saved = window.sessionStorage.getItem(STORAGE_KEY);
      if (saved) return JSON.parse(saved) as AiChatMessage[];
    } catch {
      // ignore storage errors
    }
    return [];
  });
  const [input, setInput] = useState('');
  const [streaming, setStreaming] = useState(false);
  const abortRef = useRef<AbortController | null>(null);
  const scrollRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    try {
      const clean = messages.map((m) => ({ ...m, streaming: false }));
      window.sessionStorage.setItem(STORAGE_KEY, JSON.stringify(clean.slice(-24)));
    } catch {
      // ignore
    }
  }, [messages]);

  useEffect(() => {
    if (scrollRef.current) {
      scrollRef.current.scrollTop = scrollRef.current.scrollHeight;
    }
  }, [messages, open]);

  useEffect(() => {
    if (!open) return;
    void api
      .getAiStatus()
      .then((res) => {
        setStatus(res);
        setStatusError(null);
      })
      .catch((err) => {
        setStatusError(err instanceof ApiError ? err.message : 'Unable to reach AI backend');
      });
  }, [open]);

  const sendMessage = async (promptText: string) => {
    const trimmed = promptText.trim();
    if (!trimmed || streaming) return;

    const historyPayload = messages
      .filter((m) => !m.error && m.content.trim().length > 0)
      .slice(-12)
      .map((m) => ({ role: m.role, content: m.content }));

    const userMsg: AiChatMessage = {
      id: `u-${Date.now()}`,
      role: 'user',
      content: trimmed,
    };
    const assistantId = `a-${Date.now() + 1}`;
    const assistantPlaceholder: AiChatMessage = {
      id: assistantId,
      role: 'assistant',
      content: '',
      toolsUsed: [],
      citations: [],
      streaming: true,
    };

    setMessages((prev) => [...prev, userMsg, assistantPlaceholder]);
    setInput('');
    setStreaming(true);

    const controller = new AbortController();
    abortRef.current = controller;

    try {
      const res = await api.streamAiChat(trimmed, historyPayload, controller.signal);
      if (!res.body) {
        throw new Error('Streaming response body unavailable.');
      }

      const reader = res.body.getReader();
      const decoder = new TextDecoder();
      let buffer = '';

      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });

        const frames = buffer.split('\n\n');
        buffer = frames.pop() ?? '';

        for (const frame of frames) {
          const line = frame
            .split('\n')
            .find((l) => l.startsWith('data: '));
          if (!line) continue;

          try {
            const evt = JSON.parse(line.slice(6));
            if (evt.type === 'delta' && typeof evt.text === 'string') {
              setMessages((prev) =>
                prev.map((m) =>
                  m.id === assistantId ? { ...m, content: m.content + evt.text } : m
                )
              );
            } else if (evt.type === 'tool_call' && typeof evt.tool === 'string') {
              setMessages((prev) =>
                prev.map((m) =>
                  m.id === assistantId
                    ? {
                        ...m,
                        toolsUsed: m.toolsUsed?.includes(evt.tool)
                          ? m.toolsUsed
                          : [...(m.toolsUsed ?? []), evt.tool],
                      }
                    : m
                )
              );
            } else if (evt.type === 'citations' && Array.isArray(evt.sources)) {
              setMessages((prev) =>
                prev.map((m) =>
                  m.id === assistantId
                    ? { ...m, citations: evt.sources as AiCitation[] }
                    : m
                )
              );
            } else if (evt.type === 'error') {
              setMessages((prev) =>
                prev.map((m) =>
                  m.id === assistantId
                    ? {
                        ...m,
                        error: evt.detail || 'Gemini encountered an error.',
                        streaming: false,
                      }
                    : m
                )
              );
            } else if (evt.type === 'done') {
              setMessages((prev) =>
                prev.map((m) =>
                  m.id === assistantId
                    ? {
                        ...m,
                        toolsUsed: Array.isArray(evt.tools_used) ? evt.tools_used : m.toolsUsed,
                        citations: Array.isArray(evt.citations) ? evt.citations : m.citations,
                        streaming: false,
                      }
                    : m
                )
              );
            }
          } catch {
            // ignore malformed SSE chunk
          }
        }
      }
    } catch (err) {
      if ((err as Error)?.name === 'AbortError') {
        setMessages((prev) =>
          prev.map((m) =>
            m.id === assistantId ? { ...m, streaming: false } : m
          )
        );
      } else {
        const msg = err instanceof ApiError ? err.message : (err as Error)?.message || 'Connection failed';
        setMessages((prev) =>
          prev.map((m) =>
            m.id === assistantId
              ? { ...m, error: msg, streaming: false }
              : m
          )
        );
      }
    } finally {
      abortRef.current = null;
      setStreaming(false);
      setMessages((prev) =>
        prev.map((m) => (m.id === assistantId ? { ...m, streaming: false } : m))
      );
    }
  };

  return (
    <>
      {/* Floating Launcher Button */}
      {!open && (
        <button
          type="button"
          onClick={() => setOpen(true)}
          aria-label="Open AI Operations Assistant"
          className="fixed bottom-5 right-5 z-40 inline-flex items-center gap-2.5 px-4 py-3 rounded-full bg-indigo-600 hover:bg-indigo-500 text-white shadow-2xl shadow-indigo-950/80 border border-indigo-400/40 transition cursor-pointer"
        >
          <Sparkles className="w-4 h-4" />
          <span className="text-xs font-semibold tracking-tight">AI Ops Assistant</span>
          {overview && (
            <span
              className={`w-2 h-2 rounded-full ${
                overview.has_quorum ? 'bg-emerald-300' : 'bg-rose-300'
              }`}
            />
          )}
        </button>
      )}

      {/* Expandable Chat Drawer */}
      {open && (
        <div
          className={`fixed bottom-4 right-4 z-50 flex flex-col bg-[#0b1120] border border-slate-700/90 rounded-2xl shadow-2xl shadow-black/70 overflow-hidden transition-all duration-200 ${
            expanded
              ? 'w-[calc(100vw-2rem)] sm:w-[680px] h-[calc(100vh-3rem)] max-h-[760px]'
              : 'w-[calc(100vw-2rem)] sm:w-[430px] h-[600px] max-h-[calc(100vh-2rem)]'
          }`}
        >
          {/* Header */}
          <div className="px-4 py-3 bg-[#0f172a] border-b border-slate-800 flex items-center justify-between gap-2">
            <div className="flex items-center gap-2.5 min-w-0">
              <div className="w-8 h-8 rounded-lg bg-indigo-500/20 border border-indigo-400/30 flex items-center justify-center shrink-0">
                <Bot className="w-4 h-4 text-indigo-300" />
              </div>
              <div className="min-w-0">
                <div className="text-xs font-semibold text-slate-100 truncate">
                  AI Operations Assistant
                </div>
                <div className="text-[10px] font-mono text-slate-400 truncate">
                  {status?.model ?? 'gemini-2.5-flash'} · Read-Only Tools + RAG
                </div>
              </div>
            </div>

            <div className="flex items-center gap-1">
              <button
                type="button"
                onClick={() => setMessages([])}
                title="Clear conversation"
                className="p-1.5 rounded-lg text-slate-400 hover:text-slate-200 hover:bg-slate-800 cursor-pointer"
              >
                <Trash2 className="w-3.5 h-3.5" />
              </button>
              <button
                type="button"
                onClick={() => setExpanded((v) => !v)}
                title={expanded ? 'Compact view' : 'Expand panel'}
                className="hidden sm:inline-flex p-1.5 rounded-lg text-slate-400 hover:text-slate-200 hover:bg-slate-800 cursor-pointer"
              >
                {expanded ? <Minimize2 className="w-3.5 h-3.5" /> : <Maximize2 className="w-3.5 h-3.5" />}
              </button>
              <button
                type="button"
                onClick={() => setOpen(false)}
                title="Minimize"
                className="p-1.5 rounded-lg text-slate-400 hover:text-slate-200 hover:bg-slate-800 cursor-pointer"
              >
                <ChevronDown className="w-4 h-4" />
              </button>
              <button
                type="button"
                onClick={() => setOpen(false)}
                aria-label="Close AI Assistant"
                className="p-1.5 rounded-lg text-slate-400 hover:text-slate-200 hover:bg-slate-800 cursor-pointer"
              >
                <X className="w-4 h-4" />
              </button>
            </div>
          </div>

          {/* Live Cluster Context Strip */}
          <div className="px-4 py-2 bg-[#080d19] border-b border-slate-800/80 flex flex-wrap items-center gap-2 text-[11px] font-mono">
            {overview ? (
              <>
                <span
                  className={`px-1.5 py-0.5 rounded border ${
                    overview.has_quorum
                      ? 'bg-emerald-500/10 text-emerald-300 border-emerald-500/30'
                      : 'bg-rose-500/15 text-rose-300 border-rose-500/40'
                  }`}
                >
                  {overview.cluster_health}
                </span>
                <span className="text-slate-300">
                  Leader: {overview.current_leader_label ?? 'None'}
                </span>
                <span className="text-slate-400">T#{overview.current_term}</span>
                <span className="text-slate-400">Commit #{overview.committed_index}</span>
              </>
            ) : (
              <span className="text-slate-500">Waiting for cluster telemetry...</span>
            )}
            <span className="ml-auto text-slate-500 uppercase">{authRole}</span>
          </div>

          {/* Gemini Key / Status Warning */}
          {(statusError || (status && !status.configured)) && (
            <div className="mx-3 mt-3 p-2.5 rounded-lg bg-amber-500/10 border border-amber-500/30 text-[11px] text-amber-200 flex items-start gap-2">
              <AlertCircle className="w-4 h-4 shrink-0 mt-0.5 text-amber-400" />
              <span>
                {statusError ??
                  'GEMINI_API_KEY is not configured in backend/.env. Set GEMINI_API_KEY on the backend to enable live AI diagnostics.'}
              </span>
            </div>
          )}

          {/* Messages Area */}
          <div ref={scrollRef} className="flex-1 overflow-y-auto p-4 space-y-3">
            {messages.length === 0 ? (
              <div className="space-y-4">
                <div className="p-3.5 rounded-xl bg-[#080d19] border border-slate-800 text-xs text-slate-300 leading-relaxed">
                  Ask me about live cluster leadership, replication lag, write rejections, or
                  QuorumVault&apos;s Raft architecture. I query read-only backend cluster tools and
                  grounded documentation ({status?.indexed_docs.length ?? 7} indexed docs).
                </div>
                <div>
                  <div className="text-[11px] font-medium text-slate-400 mb-2">
                    Suggested Operational Queries
                  </div>
                  <div className="flex flex-wrap gap-1.5">
                    {SUGGESTED_PROMPTS.map((q) => (
                      <button
                        key={q}
                        type="button"
                        onClick={() => void sendMessage(q)}
                        className="text-left px-2.5 py-1.5 rounded-lg bg-[#0f172a] hover:bg-slate-800 border border-slate-800 hover:border-indigo-500/40 text-[11px] text-slate-300 transition cursor-pointer"
                      >
                        {q}
                      </button>
                    ))}
                  </div>
                </div>
              </div>
            ) : (
              messages.map((msg) => (
                <div
                  key={msg.id}
                  className={`flex flex-col ${
                    msg.role === 'user' ? 'items-end' : 'items-start'
                  }`}
                >
                  <div
                    className={`max-w-[92%] rounded-xl px-3.5 py-2.5 ${
                      msg.role === 'user'
                        ? 'bg-indigo-600/25 border border-indigo-500/40 text-xs text-slate-100'
                        : 'bg-[#080d19] border border-slate-800 w-full'
                    }`}
                  >
                    {msg.role === 'user' ? (
                      <p className="whitespace-pre-wrap">{msg.content}</p>
                    ) : (
                      <div className="space-y-2.5">
                        {/* Live tool-call pills */}
                        {msg.toolsUsed && msg.toolsUsed.length > 0 && (
                          <div className="flex flex-wrap gap-1">
                            {msg.toolsUsed.map((tool) => (
                              <span
                                key={tool}
                                className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded bg-slate-800/90 border border-slate-700 text-[10px] font-mono text-sky-300"
                              >
                                <Wrench className="w-2.5 h-2.5" />
                                {tool}
                              </span>
                            ))}
                          </div>
                        )}

                        {msg.content ? (
                          <MarkdownContent text={msg.content} />
                        ) : msg.streaming ? (
                          <div className="flex items-center gap-2 text-xs text-slate-400">
                            <span className="w-2 h-2 rounded-full bg-indigo-400 animate-pulse" />
                            Analyzing live cluster state &amp; documentation...
                          </div>
                        ) : null}

                        {msg.error && (
                          <div className="p-2.5 rounded-lg bg-rose-500/15 border border-rose-500/40 text-xs text-rose-300 flex items-start gap-2">
                            <AlertCircle className="w-4 h-4 shrink-0 mt-0.5 text-rose-400" />
                            <span>{msg.error}</span>
                          </div>
                        )}

                        {/* Grounded RAG Citations */}
                        {msg.citations && msg.citations.length > 0 && (
                          <div className="pt-2 border-t border-slate-800/90">
                            <div className="text-[10px] uppercase tracking-wider text-slate-500 mb-1 flex items-center gap-1">
                              <BookOpen className="w-3 h-3" /> Sources Cited
                            </div>
                            <div className="flex flex-wrap gap-1.5">
                              {msg.citations.map((c) => (
                                <span
                                  key={c.chunk_id}
                                  title={`Similarity: ${c.score}`}
                                  className="px-2 py-0.5 rounded bg-indigo-500/10 border border-indigo-500/25 text-[10px] font-mono text-indigo-300"
                                >
                                  {c.source} · {c.section}
                                </span>
                              ))}
                            </div>
                          </div>
                        )}
                      </div>
                    )}
                  </div>
                </div>
              ))
            )}
          </div>

          {/* Composer */}
          <form
            onSubmit={(e) => {
              e.preventDefault();
              void sendMessage(input);
            }}
            className="p-3 bg-[#0f172a] border-t border-slate-800 flex items-center gap-2"
          >
            <input
              type="text"
              value={input}
              onChange={(e) => setInput(e.target.value)}
              placeholder="Ask about leader election, partitions, lag, or architecture..."
              className="flex-1 px-3 py-2 rounded-lg bg-[#080d19] border border-slate-700 text-xs text-slate-100 placeholder:text-slate-500 focus:outline-none focus:border-indigo-500"
            />
            {streaming ? (
              <button
                type="button"
                onClick={() => abortRef.current?.abort()}
                title="Stop streaming"
                className="p-2 rounded-lg bg-rose-600 hover:bg-rose-500 text-white cursor-pointer"
              >
                <Square className="w-4 h-4" />
              </button>
            ) : (
              <button
                type="submit"
                disabled={!input.trim()}
                aria-label="Send message"
                className="p-2 rounded-lg bg-indigo-600 hover:bg-indigo-500 text-white disabled:opacity-40 cursor-pointer"
              >
                <Send className="w-4 h-4" />
              </button>
            )}
          </form>
        </div>
      )}
    </>
  );
};
