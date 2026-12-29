# mini-ray contributor instructions

## GitHub issue closure

- Before merging, compare the changes and test results with each linked issue’s
  acceptance criteria. Keep partially addressed issues open and reference them
  with `Refs #123`.
- For each completed issue, include a separate closing reference such as
  `Fixes #123` in the pull request description or a commit message that will
  reach the default branch. For a squash merge, preserve the references in the
  pull request description or final commit message.
- After pushing or merging, verify that the fix reached the remote default
  branch. Check each issue with `gh issue view 123 --json state`.
- If a completed issue is still open, close it as completed with a comment
  linking the merged commit, the tests run and their results, and any remaining
  limitations or follow-up issues. Avoid duplicate comments. If closure is
  blocked, report the open issue and the blocker.
- Verify the final issue states before reporting completion. List closed issues
  separately from outstanding work.
