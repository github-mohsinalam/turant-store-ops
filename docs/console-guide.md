# Reading the console

A guide to the store console's screen: what each part shows and how to act
on it. For how the console is built, see [console.md](console.md).

The console is for one dark-store manager. It answers one question: **which
orders are stuck right now, at which step, and for how long.** It refreshes
every 5 seconds on its own.

![The console during a stall run, with numbered parts](./images/console-annotated.png)

## The screen, part by part

| # | part | what it tells you |
|---|---|---|
| 1 | Store | Which store this screen covers: `DEL-07 · Lajpat Nagar`. |
| 2 | Freshness badge | Whether the screen can be trusted as live. Green means yes. See "Can I trust the screen?" below. |
| 3 | Open orders | Orders the store is still responsible for: received, but not yet handed to a rider or cancelled. |
| 4 | At risk | Open orders that are stuck past their limit. The card turns red when this is above 0. |
| 5 | Worst breach | How long the longest-stuck order has been past its limit. |
| 6 | Data age | How far behind the screen is. A few seconds is normal; above 30 seconds the badge turns amber. |
| 7 | Needs action | One card per stuck order, the longest-stuck first. **Start here.** |
| 8 | Open orders table | Every open order, at-risk ones first (red rows), then the rest, longest in their step first. |
| 9 | At-risk row | A stuck order in the table: red tint and a red pill naming the problem. The same orders as the cards in 7. |
| 10 | Recently resolved | Problems cleared in the last 15 minutes, newest first: how long each lasted and what cleared it. |

### The open orders table (8)

| column | meaning |
|---|---|
| Order | The last 6 characters of the order ID, short enough to read out over a phone. |
| Stage | The step the order is at. Stuck orders show the problem in a red pill instead. |
| In stage | How long the order has been at this step. |
| Pending | Items not yet picked, with quantities. Long lists end with "+n more". |
| Who | The picker on the order, or the rider once one is assigned. |

## An alert card

![One alert card, with lettered parts](./images/console-card.png)

| | part | in this card |
|---|---|---|
| A | The problem | Slow picking. |
| B | For how long | 29 s past the limit. |
| C | Which order, at which step | Order `2ABBJR`, at Picking. |
| D | What is still pending | Potato chips, salted 90 g, 2 packs: the shelf to walk to. |
| E | Who to chase | Picker EMP-01. |

**Reading B against the table.** The table shows `2ABBJR` at 5.5 min in
stage; the card shows 29 s. "In stage" counts from when picking started;
the card counts from when the 5-minute limit was passed. 5 min plus 29 s is
about 5.5 min.

## The four problems

| card says | the order is stuck between | limit | what to do |
|---|---|---|---|
| Not started | received and picking started | 2 min | Nobody has picked up the job: assign a picker. |
| Slow picking | picking started and all items picked | 5 min | Walk to the shelf for the pending items, or chase the picker. |
| Waiting for rider | packed and a rider assigned | 3 min | Escalate to fleet. |
| Rider not collected | rider assigned and handed over | 4 min | Call the rider named on the card. |

A card stays until the order moves on. It then moves to Recently resolved,
with what cleared it: for example "picking started", or "cancelled". Once
an order is handed over it leaves the screen; delivery is not the store's
step.

## Can I trust the screen?

![The four freshness states](./images/console-states.png)

| badge | means | what to do |
|---|---|---|
| **Live** (green) | Data is at most 30 s old. | Trust the screen. |
| **Behind** (amber) | No new data for more than 30 s. Either the pipeline is behind, or the store is quiet and nothing has happened. The screen cannot tell which. | Treat the numbers as "at least this bad". If orders are clearly moving in the store, report it. |
| **No data yet** (amber) | The pipeline has written nothing for this store yet, for example just after a start. | Wait for the first data; until then the screen shows nothing to act on. |
| **Offline** (red) | The console cannot reach its data. The last data stays on screen, greyed out, with the time it arrived. | Do not act on the screen; check the orders another way. |

**Why durations stop when the data stops.** Every time on the screen is
measured from the times stamped on the store's own events, not from the
wall clock. If no new events arrive, "for how long" stops growing and the
data age grows instead, so the screen never claims more than its data shows.
When the badge is amber, add the data age to any duration for the real
figure.

## Good to know

- Keep the console tab in front. Browsers slow down hidden tabs, and the
  screen can then lag by up to a minute.
- An order with no events at all never reaches the screen: the console sees
  only what the store's systems report.