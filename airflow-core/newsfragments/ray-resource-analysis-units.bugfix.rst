Include historical Ray worker CPU and memory samples with missing units in AI resource analysis.
Summarize the full monitoring period with bounded time windows and anomaly examples.
The existing ``ray_resource_analysis_max_samples`` setting now controls database batch size.
Track CPU and memory sampling independently. Compare CPU only during overlapping observations
and require at least 80% continuous coverage in each of four consecutive windows for a memory growth trend.
Give separate, evidence-backed sizing recommendations for worker CPU and memory.
Require sustained pressure for increases, limit each increase to 50%, and respect configured worker ceilings.
Withhold reductions when Actor concurrency cannot be verified. Render observations and advice from checked values.
