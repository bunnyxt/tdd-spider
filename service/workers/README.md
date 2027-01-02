# HTTP Workers

Workers forward HTTP requests to an upstream API. Spider only depends on the
request and response format, so you can use any compatible implementation.

**Spider does not currently support worker authentication.** The worker must
accept requests from Spider without requiring credentials.

## Templates

Deploy the file or directory for your platform using its Node.js runtime.
Each implementation is self-contained.

| [Template](template/) | Service |
| --- | --- |
| `aws_lambda.mjs` | AWS Lambda with a Function URL |
| `gcp_cloud_run/` | Google Cloud Run functions |
| `azure_function_app/` | Azure Functions |

## Adding a worker

For a proxy that forwards responses unchanged, use a copy of the generic
template. **Replace the example `baseUrl` with the intended upstream API URL.**

If the worker needs custom processing, such as trimming a response, create
a directory under `service/workers/`. Name it after its purpose in snake_case.
Copy only the platform implementations you need from `template/`, keeping
their layout. Make your changes in the new directory. The following example
shows the layout for `video_view_stats`.

```text
service/workers/
├── template/
└── video_view_stats/
    ├── aws_lambda.mjs
    ├── azure_function_app/
    └── gcp_cloud_run/
```

After deployment, verify the response and register the worker under the
appropriate endpoint in `service/endpoints.json`. See the
[example configuration](../endpoints.json.example).
