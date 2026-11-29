# 20M-row minute summary with audited persistence

Both arm orders ran at source revision `fff3a849eedd593905ef09a6738e558a520598d8` on GitHub-hosted runners with disk-backed MinIO. Each arm returned exact results and recorded 1,068 durable audit acknowledgements with zero timeouts, failures or saturation. Each trial contains its unmodified decision and raw compressed warm samples, plus seed, restart and runner evidence.

[Workflow and original artifacts](https://github.com/explise/verdigris/actions/runs/46314032508)
