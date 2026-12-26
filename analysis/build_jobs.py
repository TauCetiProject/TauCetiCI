"""GitHub stores the reusable workflow caller in the job name in newer records."""

# Match only the known caller. Other workflows may reuse the same leaf job name.
BUILD_NAMES = ("sandboxed-build", "pr-build / sandboxed-build")
