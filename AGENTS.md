# Project maintenance

The user asked that this folder stay aligned with the latest agreed project plan.

- Read README.md, docs/project-plan.md, docs/system-design.md, and the task-relevant documents before making changes.
- The user's latest explicit decisions take precedence over existing documents. When scope, architecture, technology, servers, or benchmark requirements change, update the plan and every affected document in the same change.
- Treat docs/project-plan.md as the roadmap and docs/system-design.md as the architecture overview. Keep the PostgreSQL, live-benchmark, logging, and checklist documents consistent with them.
- Do not start building until the user gives a separate go-ahead. Approval of the plan or documents is not approval to build.
- Preserve the three phases and their gates. Do not start phase 3 rentals until the phase 2 gate passes.
- As code is added, keep commands, configuration, schemas, API behavior, scripts, and documents consistent. Link evidence before marking a checklist item complete.
- Research is parked in docs/future_research.md. Do not work on it unless the user reopens it.
- Separate planned capabilities from verified behavior, and label estimates. Speed and recovery claims need recorded measurements and a passing check. Retries and repeated records do not count as new transactions.
- Keep documentation understandable to a final-year engineering student.
- Do not recreate removed generated diagrams, image prompts, or asset folders unless requested.
- When editing documents, check links, code fences, and consistency. Do not run infrastructure or performance tests for documentation-only changes.

## Money

- Never create anything that costs money without the user's yes, each time. State the expected cost and hours first.
- Do not silently add paid services, bigger servers, or extra servers. PayStorm uses 3 data servers and at most 3 app servers, plus 2 load generators (4 vCPU / 8 GB each) and 1 monitoring server. That is 9 servers at most, and the account allows 10.
- Every cloud session needs a time limit, automatic shutdown, and a final check that no servers, clusters, volumes, or load balancers are left. The hard stop for the whole project is $35.

## Git

- Commit and push directly to `main`. Do not create separate branches.
- Commits and pushes use only the user's own identity.
- Never add an AI assistant as author, co-author, or collaborator, and never mention one in commit messages or pull requests.
