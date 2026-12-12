<script lang="ts">
  import { createQuery } from "@tanstack/svelte-query";
  import { AlertTriangle } from "@lucide/svelte";
  import { api, appPath, type ProviderStatus } from "./api";
  import { providerStatusSummary } from "./providerStatus";

  type Operations = {
    clients: Record<string, { lastScanAt: string | null; inventoryStale: boolean; submissionAvailable: boolean }>;
    maintenance: { kind: string; overdue: boolean; exhausted: boolean }[];
  };
  const operations = createQuery({
    queryKey: ["operations-health"],
    queryFn: () => api<Operations>("/health/operations"),
    refetchInterval: 30000
  });
  const warnings = $derived([
    ...Object.entries($operations.data?.clients ?? {}).flatMap(([name, client]) => [
      ...(client.inventoryStale ? [`${name} inventory is stale. ${client.lastScanAt ? "Last scan " + new Date(client.lastScanAt).toLocaleString() : "No completed scan"}.`] : []),
      ...(!client.submissionAvailable ? [`${name} download submission is unavailable.`] : [])
    ]),
    ...($operations.data?.maintenance ?? []).filter(s => s.overdue || s.exhausted)
      .map(s => `${s.kind.replaceAll("_", " ")} ${s.exhausted ? "exhausted its retries" : "is overdue"}.`)
  ]);
  const providers = createQuery({
    queryKey: ["providers"],
    queryFn: () => api<ProviderStatus[]>("/api/v1/providers")
  });
  const affected = $derived(
    ($providers.data ?? []).filter((provider) =>
      ["cooldown", "blocked", "paused"].includes(provider.state)
    )
  );
</script>

{#if warnings.length}
  <div class="provider-banner" role="status">
    <AlertTriangle size={17} />
    <div><strong>Operations need attention</strong><span>{warnings.join(" ")}</span></div>
  </div>
{/if}
{#if affected.length}
  <div class="provider-banner" role="status">
    <AlertTriangle size={17} />
    <div>
      <strong>External services are limited</strong>
      <span>
        {affected.map(providerStatusSummary).join("; ")}.
        Cached library data remains available.
      </span>
    </div>
    <a href={appPath("/preferences#api-safety")}>Review</a>
  </div>
{/if}
