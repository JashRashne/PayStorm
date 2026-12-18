# Project maintenance

The user asked that this folder stay aligned with the latest agreed project plan.

- Read README.md, docs/project-plan.md, docs/system-design.md, and the task-relevant specifications before making changes.
- Latest explicit user decisions take precedence over existing documents. Update the roadmap and every affected specification in the same change when scope, architecture, technology, infrastructure, or benchmark requirements change.
- Treat docs/project-plan.md as the requirements/progress roadmap and docs/system-design.md as the architecture overview. Keep the PostgreSQL, live-benchmark, logging, and evidence documents consistent with them.
- As implementation is added, keep commands, configuration, schemas/migrations, API behavior, scripts, and documents consistent. Link verification evidence before marking checklist items complete.
- Preserve the agreed phase structure and current scope. Phase 4 remains a title only until the user expands it.
- Research is parked in docs/future_research.md. Focus on implementation, correctness, observability, recovery, and benchmarking; do not implement research controllers or pursue paper experiments unless the user reopens that work.
- Distinguish planned capabilities from verified behavior. Throughput and recovery claims need recorded measurements and transaction reconciliation; retries and replay records do not count as new unique transactions.
- Keep the VM count, rental window, component placement, and resource assumptions consistent with the current plan. Do not silently add paid services or extra machines.
- Keep documentation changes understandable to a final-year engineering student; introduce components through the planned phases.
- Do not recreate removed generated diagrams, image prompts, or asset folders unless requested. Keep this folder focused on current project work.
- When editing documents, check relative links, code fences, scope consistency, and preservation of the four-phase plan. Do not run infrastructure or performance tests for documentation-only changes.
