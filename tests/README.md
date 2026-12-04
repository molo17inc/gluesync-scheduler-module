# Gluesync Scheduler Module (aka Chronos) Tests

This directory contains tests for the Gluesync Scheduler Module (aka Chronos). These tests are designed to verify the functionality of the scheduler module, including the creation, updating, and execution of cron jobs.

## Test Structure

The tests are organized into three main categories:

1. **Cron Job Tests** (`test_cron_jobs.py`): Tests the creation, updating, and execution of cron jobs through the scheduler module.
2. **CoreHub Integration Tests** (`test_corehub_integration.py`): Tests the integration with the CoreHub API through the SDK.
3. **API Tests** (`test_api.py`): Tests the REST API endpoints for managing scheduled jobs.

## Running Tests Locally

To run the tests locally, you'll need to have Python 3.9+ installed and the required dependencies.

### Setup

1. Install the required dependencies:

   ```bash
   pip install -r requirements.txt
   pip install pytest pytest-cov python-dotenv
   ```

2. Create a test environment file (`.env.test`) with the following variables:

   ```env
   DB_URL=sqlite:///./tests/data/test_scheduler.db
   DEBUG=True
   GLUESYNC_HOST=http://localhost:8080
   GLUESYNC_LICENSE_FILE=gs-license.dat
   GLUESYNC_MODULE_TAG=chronos
   SSL_ENABLED=False
   ```

3. Create a mock license file for testing:

   ```bash
   echo "mock-license-content" > gs-license.dat
   ```

### Running Tests

You can use the provided scripts to run tests:

```bash
# Run all tests
./run_tests.sh

# Run a specific test file
./run_tests.sh tests/test_cron_jobs.py

# Run tests in Docker environment
./run_tests.sh --docker
```

Or use pytest directly:

```bash
# Run all tests
pytest tests/ -v

# Run a specific test file
pytest tests/test_cron_jobs.py -v

# Run tests with coverage report
pytest tests/ -v --cov=. --cov-report=term --cov-report=html:coverage-report
```

### Test Scripts

The test scripts are organized as follows:

- `run_tests.sh`: Main wrapper script in the root directory
- `tests/run_tests.sh`: Script to run tests with proper environment setup
- `tests/scripts/run_single_test.sh`: Script to run a single test file
- `tests/scripts/run_tests_in_docker.sh`: Script to run tests in Docker environment

## CI/CD Integration

What the `test` job runs (including the test files it leaves out) is in [Quality gates](../AGENTS.md#quality-gates).

## Test Environment

The tests use a SQLite database for testing, which is created and destroyed during the test run. The tests also mock the CoreHub API to avoid dependencies on external services.

## Adding New Tests

The rules for tests (no real service or network, time passed in, a fix with the test that reproduces it, new files inside the CI selection) are in [AGENTS.md](../AGENTS.md#review-rules).
