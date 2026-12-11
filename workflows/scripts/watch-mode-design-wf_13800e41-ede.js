export const meta = {
  name: 'watch-mode-design',
  description: 'Design optimal negative-trigger mechanism for Run Ledger job completion',
  phases: [{ title: 'Design' }, { title: 'Verify' }],
}

const DIMENSIONS = [
  {
    key: 'architecture',
    prompt: `Analyze the following approaches for implementing negative-trigger job completion notification in Run Ledger. Evaluate based on: simplicity, token efficiency, reliability, and compatibility with 429pro constraints (no sacct, MinJobAge=300).

Approaches to evaluate:
1. Helper --watch mode: Run helper as long-lived process that polls squeue and exits when all jobs disappear
2. Python polling script: Local Python script polls helper's state endpoint at intervals
3. Bash polling script: Shell script with squeue polling
4. File-based webhook: Job script writes completion marker to shared filesystem

429pro constraints:
- Slurm 23.11, no sacct available
- MinJobAge=300 (jobs disappear from squeue after 5 minutes of completion)
- No event subscription mechanism in current Slurm setup

Provide: (a) Which is MOST suitable for 429pro's constraints, (b) Token efficiency ranking, (c) Critical failure modes for each. Return your analysis as a structured list.`
  },
  {
    key: 'implementation',
    prompt: `Design the具体 implementation for the recommended negative-trigger mechanism. Include:
1. Helper command signature (CLI args/json input)
2. Polling interval recommendations (consider MinJobAge=300)
3. Exit conditions and return codes
4. How Windows vs Linux clients would invoke this
5. Error handling for SSH disconnections during watch

Return the design as a structured list with implementation details.`
  }
]

const results = await pipeline(
  DIMENSIONS,
  d => agent(d.prompt, {label: `design:${d.key}`, phase: 'Design'}),
  review => parallel(review.findings.map(f => () =>
    agent(`Adversarially verify: ${f.title}`, {label: `verify:${f.file}`, phase: 'Verify', schema: {
      type: 'object',
      properties: {
        verdict: {type: 'string', enum: ['CONFIRMED', 'PLAUSIBLE', 'UNLIKELY']},
        concerns: {type: 'array', items: {type: 'string'}}
      }
    }})
      .then(v => ({...f, verdict: v?.verdict || 'UNSPECIFIED', concerns: v?.concerns || []}))
  ))
)

const confirmed = results.flat().filter(f => f?.verdict === 'CONFIRMED' || (f?.verdict === 'PLAUSIBLE' && (!f.concerns || f.concerns.length === 0)))
return { confirmed, summary: 'watch-mode-design completed' }