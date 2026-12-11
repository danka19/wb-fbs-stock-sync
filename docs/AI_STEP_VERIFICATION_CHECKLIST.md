# Verification checklist

1. Validate the normal CLI path and one meaningful variation for each changed boundary.
2. Check the affected failure paths, including malformed input, no-op behavior, partial success, and restart after an uncertain write.
3. Run the complete local suite when behavior or external request preparation changes.
4. Verify the Git diff and keep credentials, live inputs and state out of the repository.
5. State which behavior was verified with a simulator and which was exercised against a real API.
