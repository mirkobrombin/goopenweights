# Go Open Weights

**What would it cost to run your coding workload on DeepSeek?**

Go Open Weights reads your local coding agent history and estimates the cost of switching to DeepSeek V4.1 Flash across providers such as Ollama Cloud, Fireworks AI, OpenCode and OpenRouter.

You can try a partial switch. For example, select just your Claude Code sessions to see what moving that work would cost, then add Codex to see whether both would fit in the same plan.

[Open the viewer](https://goopenweights.bromb.in/) · [How estimates work](#how-estimates-work) · [Privacy](#privacy)

## Quick start

You'll need Python 3 with `curses` and a browser. The scanner uses the Python standard library. It has been tested on Linux with Python 3.12.

Run this command from the repository directory.

```sh
python3 agent_audit.py
```

1. Type `y` to accept the disclaimer, choose your agents and press Enter to scan all available history.
2. When the viewer opens, accept the notice to load your results. Your browser may ask for local network access.
3. In **Workloads**, select the models you want to move. In **Method**, choose whether you'd run DeepSeek through Pi or Claude Code.
4. In **Results**, switch between providers to compare monthly fees, included usage and extra charges. Open **Show the calculation** to check the math.

The scanner saves `go-open-weights-report/report.json`. If the browser blocks automatic import or the two-minute link expires, open the viewer and choose that file. You can compare as many scenarios as you like without scanning again.

**Prefer to stay offline?** Download the repository, run `python3 agent_audit.py --no-open`, then open `index.html` in your browser and choose the JSON file.

## Reading the results

| Figure | What it tells you |
| --- | --- |
| Current subscriptions | The list price of plans the scanner can identify. Shared accounts count once. |
| API equivalent | What your recorded usage would cost at public API rates. |
| Migration estimate | What the selected work would cost on the destination provider, including any modeled overage. |

Suppose a plan costs **$100 a month** and includes **$300 in credits**. If your workload uses $269 in credits, you pay $100 and have $31 left. If it uses $350, you pay $150 with paid extras enabled at the same rates. Shorter usage windows and concurrency limits can also affect whether a plan fits.

Use **Export plan** to save an interactive offline HTML report, download Markdown or CSV, print the plan or save it as a PDF.

## How estimates work

The scanner looks for Claude Code, Codex, Pi, Pi with Claude Bridge, Antigravity, OpenCode and Cursor. What it can measure depends on what each agent logs.

The default forecast uses recorded calls and input tokens per model over the last 30 calendar days, including today. If you switched models halfway through a session, each model contributes its own calls. Timestamps help estimate peak pricing and overlapping sessions. Overlap is only an approximation of simultaneous requests.

I chose **DeepSeek V4.1 Flash 1214** because it came close to Opus 5.5 and GPT-6.2 Sol in my coding tests and sometimes did better. I ran my reference tests with Pi and Ollama Cloud because Pi is a lightweight coding agent. Your projects may need a different number of calls to finish the same work.

When enough matching DeepSeek history is available, the viewer uses it to estimate cache reuse and output per call. Otherwise, it can combine your recorded workload with my reference measurements. **Method** shows which data went into your estimate.

### Why were some calls skipped?

I once found that my Claude Bridge restarted Claude after every response, repeatedly writing almost the entire context to cache. Projecting that behavior across a month made the forecast misleading.

If you are having the same issue, use my fork of the [Claude Bridge](https://github.com/mirkobrombin/pi-claude-bridge) that also makes Claude able to see images in Pi.

Go Open Weights flags sustained bursts of unusually heavy cache writes. Those calls remain in your usage history. To see how much they affect the estimate, turn off **Skip unusual cache writes in forecasts** under **Workloads**.

## Privacy

The scanner reads local session logs and may inspect local sign-in metadata to identify subscriptions. Automatic import gives the viewer in your browser one-time access to the report through a temporary connection to your computer. The viewer processes the JSON in your browser without uploading it to the website.

The viewer code sets no cookies and includes no analytics. Visiting the hosted page still exposes ordinary connection information, such as your IP address, to the hosting provider.

**Review exports before sharing.** JSON and interactive HTML reports can include local paths, session identifiers, timestamps and usage history.

## Found a mistake?

I’d love a second pair of eyes on the math. Open a GitHub issue with the scanner and viewer versions, the agent and model, your settings, the estimate you got and what you expected. A small example with invented or redacted numbers is ideal. Please leave private logs out of public issues.

## License

[MIT](LICENSE) © 2026 Mirko Brombin. The embedded fonts retain their own licenses, included in the HTML source.
