from uuid import uuid4

## supported Darshan modules for parsing.
SUPPORTED_DARSHAN_MODULES = {"POSIX", "STDIO", "LUSTRE", "HEATMAP"}
SUPPORTED_DXT_MODULES = {"DXT_POSIX", "DXT_MPIIO"}

## Static UUID4 namespace for generating uuids for logs and jobs.
STATIC_UUID4_NAMESPACE = uuid4("da00e471-3bf1-4cdf-a656-d0543c3d3370")