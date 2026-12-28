package e2e

import (
	"fmt"
	"html"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"
)

const porcupineDir = "../docs/porcupine"

type historyEvent struct {
	ClientID int    `json:"clientId"`
	Key      string `json:"key"`
	Op       string `json:"op"`
	Value    int    `json:"value"`
	Found    bool   `json:"found"`
	Call     int64  `json:"call"`
	Return   int64  `json:"return"`
	Unknown  bool   `json:"unknown,omitempty"`
}

type kvInput struct {
	Key   string
	Op    string
	Value int
}

type kvOutput struct {
	Found bool
	Value int
}

// kvModel checks per-key linearizability. State is the key's current version
// (0 means the key does not exist yet).
var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := make(map[string][]porcupine.Operation)
		for _, op := range history {
			in := op.Input.(kvInput)
			byKey[in.Key] = append(byKey[in.Key], op)
		}
		parts := make([][]porcupine.Operation, 0, len(byKey))
		for _, ops := range byKey {
			parts = append(parts, ops)
		}
		return parts
	},
	Init: func() any {
		return 0
	},
	Step: func(state, input, output any) (bool, any) {
		cur := state.(int)
		in := input.(kvInput)
		out := output.(kvOutput)
		switch in.Op {
		case "put":
			return true, in.Value
		case "get":
			if cur == 0 {
				return !out.Found, cur
			}
			return out.Found && out.Value == cur, cur
		default:
			return false, cur
		}
	},
	DescribeOperation: func(input, output any) string {
		in := input.(kvInput)
		out := output.(kvOutput)
		if in.Op == "put" {
			return fmt.Sprintf("put(%s, %d)", in.Key, in.Value)
		}
		if !out.Found {
			return fmt.Sprintf("get(%s) -> 404", in.Key)
		}
		return fmt.Sprintf("get(%s) -> %d", in.Key, out.Value)
	},
}

type porcupineSummary struct {
	Status    string
	Ops       int
	Duration  time.Duration
	TraceFile string
	Error     string
}

func checkPorcupine(group, name string, events []historyEvent) porcupineSummary {
	if len(events) == 0 {
		return porcupineSummary{Status: "N/A", Ops: 0}
	}

	ops := make([]porcupine.Operation, 0, len(events))
	for _, ev := range events {
		ops = append(ops, porcupine.Operation{
			ClientId: ev.ClientID,
			Input:    kvInput{Key: ev.Key, Op: ev.Op, Value: ev.Value},
			Output:   kvOutput{Found: ev.Found, Value: ev.Value},
			Call:     ev.Call,
			Return:   ev.Return,
		})
	}

	start := time.Now()
	res, info := porcupine.CheckOperationsVerbose(kvModel, ops, 30*time.Second)
	dur := time.Since(start)

	status := "UNKNOWN"
	switch res {
	case porcupine.Ok:
		status = "PASS"
	case porcupine.Illegal:
		status = "FAIL"
	}

	traceFile := fmt.Sprintf("%s_%s.html", group, name)
	summary := porcupineSummary{
		Status:    status,
		Ops:       len(ops),
		Duration:  dur,
		TraceFile: traceFile,
	}

	if err := os.MkdirAll(porcupineDir, 0o755); err != nil {
		summary.Error = fmt.Sprintf("create %s: %v", porcupineDir, err)
		return summary
	}
	outPath := filepath.Join(porcupineDir, traceFile)
	if err := porcupine.VisualizePath(kvModel, info, outPath); err != nil {
		summary.Error = fmt.Sprintf("write trace %s: %v", outPath, err)
	}
	return summary
}

type pageRow struct {
	Group       string
	Name        string
	Description string
	Status      string
	Ops         int
	Duration    string
	CheckTime   string
	TraceFile   string
}

func writePorcupineIndex(outDir string, rows []pageRow, commit string, generatedAt time.Time) error {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}

	passed, failed, totalOps := 0, 0, 0
	for _, r := range rows {
		totalOps += r.Ops
		switch r.Status {
		case "PASS":
			passed++
		case "FAIL":
			failed++
		}
	}

	var tableRows strings.Builder
	for _, r := range rows {
		badgeClass := "badge-na"
		switch r.Status {
		case "PASS":
			badgeClass = "badge-pass"
		case "FAIL":
			badgeClass = "badge-fail"
		}
		traceCell := `<span class="muted">—</span>`
		if r.TraceFile != "" {
			traceCell = fmt.Sprintf(`<a class="trace-link" href="%s">View trace →</a>`, html.EscapeString(r.TraceFile))
		}
		fmt.Fprintf(&tableRows, `
        <tr>
          <td>
            <div class="scenario-name">%s</div>
            <div class="scenario-desc">%s</div>
          </td>
          <td class="muted">%s</td>
          <td class="num">%d</td>
          <td><span class="badge %s">%s</span></td>
          <td class="right">%s</td>
        </tr>`,
			html.EscapeString(r.Name),
			html.EscapeString(r.Description),
			html.EscapeString(r.Group),
			r.Ops,
			badgeClass,
			html.EscapeString(r.Status),
			traceCell,
		)
	}

	page := fmt.Sprintf(`<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Raft Linearizability Reports</title>
  <style>
    :root {
      --bg: #ffffff;
      --ink: #242424;
      --muted: #6b6b6b;
      --border: #e6e6e6;
      --surface: #f9f9f9;
      --pass-bg: #eef7f1;
      --pass-ink: #1a7f37;
      --fail-bg: #fdf0f0;
      --fail-ink: #cf222e;
      --na-bg: #f3f3f3;
      --na-ink: #6b6b6b;
      --serif: Georgia, Cambria, "Times New Roman", Times, serif;
      --sans: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, Helvetica, Arial, sans-serif;
    }

    * { box-sizing: border-box; }

    body {
      margin: 0;
      background: var(--bg);
      color: var(--ink);
      font-family: var(--sans);
      line-height: 1.6;
      -webkit-font-smoothing: antialiased;
    }

    main {
      max-width: 780px;
      margin: 0 auto;
      padding: 64px 24px 80px;
    }

    .eyebrow {
      font-size: 13px;
      letter-spacing: 0.04em;
      text-transform: uppercase;
      color: var(--muted);
      margin-bottom: 12px;
    }

    h1 {
      font-family: var(--serif);
      font-size: clamp(32px, 5vw, 44px);
      font-weight: 700;
      line-height: 1.15;
      letter-spacing: -0.02em;
      margin: 0 0 16px;
    }

    .subtitle {
      font-family: var(--serif);
      font-size: 19px;
      line-height: 1.5;
      color: var(--muted);
      margin: 0 0 36px;
    }

    .stats {
      display: grid;
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 16px;
      padding: 20px 0;
      border-top: 1px solid var(--border);
      border-bottom: 1px solid var(--border);
      margin-bottom: 40px;
    }

    .stat-label {
      font-size: 12px;
      text-transform: uppercase;
      letter-spacing: 0.04em;
      color: var(--muted);
      margin-bottom: 4px;
    }

    .stat-value {
      font-family: var(--serif);
      font-size: 26px;
      font-weight: 700;
      color: var(--ink);
    }

    h2 {
      font-family: var(--serif);
      font-size: 22px;
      font-weight: 700;
      margin: 0 0 16px;
      letter-spacing: -0.01em;
    }

    .table-wrap {
      overflow-x: auto;
    }

    table {
      width: 100%%;
      border-collapse: collapse;
      font-size: 14px;
    }

    th {
      text-align: left;
      font-size: 12px;
      font-weight: 500;
      color: var(--muted);
      text-transform: uppercase;
      letter-spacing: 0.04em;
      padding: 10px 8px 10px 0;
      border-bottom: 1px solid var(--border);
    }

    td {
      padding: 16px 8px 16px 0;
      border-bottom: 1px solid var(--border);
      vertical-align: top;
    }

    th.num, td.num, th.right, td.right {
      text-align: right;
      white-space: nowrap;
      padding-right: 0;
      padding-left: 12px;
    }

    .scenario-name {
      font-weight: 600;
      color: var(--ink);
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      font-size: 13px;
    }

    .scenario-desc {
      color: var(--muted);
      font-size: 13.5px;
      margin-top: 2px;
    }

    .muted {
      color: var(--muted);
    }

    .badge {
      display: inline-block;
      padding: 3px 10px;
      border-radius: 999px;
      font-size: 11px;
      font-weight: 600;
      letter-spacing: 0.04em;
    }

    .badge-pass { background: var(--pass-bg); color: var(--pass-ink); }
    .badge-fail { background: var(--fail-bg); color: var(--fail-ink); }
    .badge-na   { background: var(--na-bg); color: var(--na-ink); }

    .trace-link {
      color: var(--ink);
      text-decoration: none;
      border-bottom: 1px solid var(--border);
      padding-bottom: 1px;
      font-weight: 500;
      transition: border-color 0.15s ease;
    }

    .trace-link:hover {
      border-color: var(--ink);
    }

    footer {
      margin-top: 48px;
      padding-top: 20px;
      border-top: 1px solid var(--border);
      font-size: 13px;
      color: var(--muted);
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      gap: 8px;
    }

    footer a {
      color: var(--muted);
      text-decoration: underline;
      text-underline-offset: 2px;
    }

    @media (max-width: 600px) {
      main { padding: 40px 18px 56px; }
      .stats { grid-template-columns: 1fr; gap: 12px; }
    }
  </style>
</head>
<body>
  <main>
    <div class="eyebrow">Raft Consensus · Porcupine Verification</div>
    <h1>Linearizability Reports</h1>
    <p class="subtitle">
      Interactive client histories recorded across 25 Kubernetes chaos scenarios — pod kills, process crashes, leader freezes, and network partitions — checked with Porcupine.
    </p>

    <section class="stats">
      <div>
        <div class="stat-label">Scenarios Checked</div>
        <div class="stat-value">%d</div>
      </div>
      <div>
        <div class="stat-label">Passed / Failed</div>
        <div class="stat-value">%d / %d</div>
      </div>
      <div>
        <div class="stat-label">Operations Verified</div>
        <div class="stat-value">%d</div>
      </div>
    </section>

    <h2>Scenarios</h2>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Scenario</th>
            <th>Group</th>
            <th class="num">Ops</th>
            <th>Result</th>
            <th class="right">Trace</th>
          </tr>
        </thead>
        <tbody>%s
        </tbody>
      </table>
    </div>

    <footer>
      <span>Commit <code>%s</code> · Generated %s</span>
      <a href="https://github.com/jathurchan/raft">github.com/jathurchan/raft</a>
    </footer>
  </main>
</body>
</html>
`,
		len(rows),
		passed,
		failed,
		totalOps,
		tableRows.String(),
		html.EscapeString(commit),
		generatedAt.UTC().Format("2006-01-02"),
	)

	return os.WriteFile(filepath.Join(outDir, "index.html"), []byte(page), 0o644)
}
