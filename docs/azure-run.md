# Check against real models

Everything else in this repository runs against a fake provider. `bench/azure.py` makes 16 calls to Azure OpenAI through the official `openai` client and the gateway. The team budget of $0.25 is the spending cap, so the gateway guards its own test.

| | |
|---|---|
| Calls | 16: plain, streamed, tool calls, fallback, client leaving early |
| Models | gpt-4.1-mini, gpt-6-sol (with `reasoning_effort: none`) |
| Tokens reported | 445 in, 893 out |
| Charged by the ledger | $0.0034 |

What it showed:

- **Charges were exact.** For all 15 calls with reported usage, the ledger equals tokens times list price, worked out separately from the gateway's code.
- **The input bound held.** It was between 2.3 and 7.9 times the real prompt size, including Urdu and Chinese prompts.
- **Fallback worked** from a deployment that does not exist to one that does.
- **An abandoned stream was charged** $0.00018, against $0.00049 for the same stream in full. The provider does not say what it billed for the first, so this is an estimate that cannot be checked here.
- **It found two bugs.** A provider's rate limit reached the client as a 502 without a wait, and a float sum charged one nano-dollar too much. Both are fixed and tested.

Prices are OpenAI's list prices from December 2026, per million tokens: gpt-4.1-mini $0.40 in, $0.10 cached, $1.60 out; gpt-6-sol $2.00, $0.20, $10.00. An Azure invoice may differ by region and contract.

This is a check of billing and compatibility. It is far too small to say anything about latency or reliability. Per-call records: `results/azure.json`.
