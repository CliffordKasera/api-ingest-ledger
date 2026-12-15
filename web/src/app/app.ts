import {
  ChangeDetectionStrategy,
  Component,
  OnInit,
  computed,
  signal,
} from '@angular/core';

interface Observation {
  id: number;
  base_code: string;
  quote_code: string;
  rate: string;
  observed_on: string;
}

interface IngestRun {
  id: number;
  source: string;
  trigger_type: 'poll' | 'webhook';
  status: 'running' | 'ok' | 'partial' | 'failed';
  attempts: number;
  error_detail: string | null;
  started_at: string;
  finished_at: string | null;
}

@Component({
  selector: 'app-root',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    <main class="shell">
      <header class="top">
        <div>
          <h1>FX Ingest Ledger</h1>
          <p>KES observations stored in PostgreSQL with idempotent poll &amp; webhook ingestion.</p>
        </div>
        <a class="btn" [href]="csvUrl()" download>Export CSV</a>
      </header>

      <section class="filters" aria-label="Filter observations">
        <label>
          Quote
          <select [value]="quote()" (change)="quote.set(readValue($event))">
            <option value="">All</option>
            <option value="USD">USD</option>
            <option value="EUR">EUR</option>
            <option value="GBP">GBP</option>
          </select>
        </label>

        <label>
          From
          <input type="date" [value]="from()" (change)="from.set(readValue($event))" />
        </label>

        <label>
          To
          <input type="date" [value]="to()" (change)="to.set(readValue($event))" />
        </label>

        <button type="button" (click)="loadAll()" [disabled]="loading()">
          {{ loading() ? 'Loading...' : 'Apply' }}
        </button>
      </section>

      @if (error()) {
        <p class="banner error" role="alert">{{ error() }}</p>
      }

      <section aria-label="Observations">
        <table>
          <thead>
            <tr>
              <th>Date</th>
              <th>Pair</th>
              <th class="num">Rate</th>
            </tr>
          </thead>
          <tbody>
            @for (row of observations(); track row.id) {
              <tr>
                <td>{{ row.observed_on }}</td>
                <td>{{ row.base_code }}/{{ row.quote_code }}</td>
                <td class="num">{{ row.rate }}</td>
              </tr>
            } @empty {
              <tr>
                <td colspan="3" class="muted">
                  {{ loading() ? 'Fetching observations...' : 'No rows match the current filter.' }}
                </td>
              </tr>
            }
          </tbody>
        </table>
      </section>

      <section class="runs" aria-label="Recent ingest runs">
        <h2>Recent ingest runs</h2>
        <ul>
          @for (run of runs(); track run.id) {
            <li>
              <span class="badge" [attr.data-status]="run.status">{{ run.status }}</span>
              <strong>{{ run.source }}</strong>
              <span>{{ run.trigger_type }}</span>
              <span>attempts: {{ run.attempts }}</span>
              @if (run.error_detail) {
                <span class="err-text">{{ run.error_detail }}</span>
              }
            </li>
          } @empty {
            <li class="muted">No runs recorded yet.</li>
          }
        </ul>
      </section>
    </main>
  `,
  styles: `
    .shell { max-width: 860px; margin: 2rem auto; padding: 0 1rem; font: 15px/1.5 system-ui, sans-serif; color: #0f172a; }
    .top { display: flex; justify-content: space-between; align-items: flex-start; gap: 1rem; margin-bottom: 1.5rem; }
    h1 { margin: 0; font-size: 1.5rem; }
    h2 { margin: 0 0 0.75rem; font-size: 1rem; }
    .top p { margin: 0.25rem 0 0; color: #475569; }
    .filters { display: flex; flex-wrap: wrap; gap: 0.75rem; align-items: end; margin-bottom: 1rem; }
    label { display: flex; flex-direction: column; gap: 0.25rem; font-size: 0.85rem; color: #334155; }
    select, input, button, .btn { padding: 0.45rem 0.7rem; border: 1px solid #cbd5e1; border-radius: 6px; background: #fff; color: #0f172a; text-decoration: none; }
    button, .btn { background: #0a66c2; border-color: #0a66c2; color: #fff; cursor: pointer; }
    button:disabled { opacity: 0.6; cursor: default; }
    table { width: 100%; border-collapse: collapse; margin-bottom: 2rem; }
    th, td { padding: 0.6rem 0.5rem; border-bottom: 1px solid #e2e8f0; text-align: left; }
    .num { text-align: right; font-variant-numeric: tabular-nums; }
    .muted { color: #64748b; }
    .banner.error { padding: 0.6rem 0.8rem; border-radius: 6px; background: #fef2f2; color: #991b1b; }
    .runs ul { list-style: none; padding: 0; margin: 0; display: grid; gap: 0.5rem; }
    .runs li { display: flex; flex-wrap: wrap; gap: 0.6rem; align-items: center; padding: 0.55rem 0.7rem; border: 1px solid #e2e8f0; border-radius: 6px; }
    .badge { padding: 0.1rem 0.45rem; border-radius: 999px; font-size: 0.75rem; text-transform: uppercase; background: #e2e8f0; }
    .badge[data-status='ok'] { background: #dcfce7; color: #166534; }
    .badge[data-status='failed'] { background: #fee2e2; color: #991b1b; }
    .err-text { color: #991b1b; font-size: 0.85rem; }
  `,
})
export class App implements OnInit {
  readonly quote = signal('');
  readonly from = signal('');
  readonly to = signal('');
  readonly observations = signal<Observation[]>([]);
  readonly runs = signal<IngestRun[]>([]);
  readonly loading = signal(false);
  readonly error = signal<string | null>(null);

  private readonly filterQuery = computed(() => {
    const params = new URLSearchParams();
    if (this.quote()) params.set('quote', this.quote());
    if (this.from()) params.set('from', this.from());
    if (this.to()) params.set('to', this.to());
    return params.toString();
  });

  readonly csvUrl = computed(() => {
    const qs = this.filterQuery();
    return qs ? `/api/observations.csv?${qs}` : '/api/observations.csv';
  });

  ngOnInit(): void {
    void this.loadAll();
  }

  readValue(event: Event): string {
    return (event.target as HTMLInputElement | HTMLSelectElement).value;
  }

  async loadAll(): Promise<void> {
    this.loading.set(true);
    this.error.set(null);
    const qs = this.filterQuery();
    const obsUrl = qs ? `/api/observations?${qs}` : '/api/observations';

    try {
      const [obsRes, runsRes] = await Promise.all([
        fetch(obsUrl),
        fetch('/api/runs?limit=8'),
      ]);
      if (!obsRes.ok || !runsRes.ok) {
        throw new Error(`API returned ${obsRes.status}/${runsRes.status}`);
      }
      const [obsData, runsData] = (await Promise.all([
        obsRes.json(),
        runsRes.json(),
      ])) as [Observation[], IngestRun[]];
      this.observations.set(obsData);
      this.runs.set(runsData);
    } catch (err) {
      this.error.set(err instanceof Error ? err.message : 'Failed to load data');
    } finally {
      this.loading.set(false);
    }
  }
}
