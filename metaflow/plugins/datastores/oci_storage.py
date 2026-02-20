import io
import json
import os
import shutil
import uuid
from tempfile import mkdtemp

from metaflow.datastore.datastore_storage import DataStoreStorage, CloseAfterUse
from metaflow.metaflow_config import DATASTORE_SYSROOT_OCI, ARTIFACT_LOCALROOT


def _check_oci_deps():
    try:
        import oci  # noqa: F401
    except ImportError:
        raise ImportError(
            "Could not import the 'oci' module. Install it with: pip install oci"
        )


def check_oci_deps(func):
    """Decorator that checks the oci SDK is available before running."""

    def _inner(*args, **kwargs):
        _check_oci_deps()
        return func(*args, **kwargs)

    return _inner


def _parse_oci_root(root):
    """Parse oci://<bucket>@<namespace>/<prefix> into (namespace, bucket, prefix)."""
    if not root.startswith("oci://"):
        raise ValueError("OCI datastore root must start with 'oci://'")
    without_scheme = root[len("oci://") :]
    if "@" not in without_scheme:
        raise ValueError(
            "OCI datastore root must be in the format oci://<bucket>@<namespace>/<prefix>"
        )
    bucket_part, rest = without_scheme.split("@", 1)
    parts = rest.split("/", 1)
    namespace = parts[0]
    prefix = parts[1].rstrip("/") if len(parts) > 1 else ""
    return namespace, bucket_part, prefix


def _get_oci_client():
    """Create an OCI ObjectStorageClient with automatic auth detection.

    Tries Instance Principals → Resource Principals → Config-based auth.
    """
    import oci

    # 1. Instance Principals
    try:
        signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
        return oci.object_storage.ObjectStorageClient(config={}, signer=signer)
    except Exception:
        pass

    # 2. Resource Principals
    try:
        signer = oci.auth.signers.get_resource_principals_signer()
        return oci.object_storage.ObjectStorageClient(config={}, signer=signer)
    except Exception:
        pass

    # 3. Config-based (~/.oci/config)
    config = oci.config.from_file()
    return oci.object_storage.ObjectStorageClient(config)


class OCIStorage(DataStoreStorage):
    TYPE = "oci"

    @check_oci_deps
    def __init__(self, root=None):
        super(OCIStorage, self).__init__(root)
        self._client = None

    @property
    def client(self):
        if self._client is None:
            self._client = _get_oci_client()
        return self._client

    @classmethod
    def get_datastore_root_from_config(cls, echo, create_on_absent=True):
        return DATASTORE_SYSROOT_OCI

    def _parsed_root(self):
        return _parse_oci_root(self.datastore_root)

    def _full_object_name(self, path):
        ns, bucket, prefix = self._parsed_root()
        path = path.lstrip("/")
        return (ns, bucket, "/".join([prefix, path]) if prefix else path)

    def is_file(self, paths):
        import oci

        results = []
        for p in paths:
            ns, bucket, obj_name = self._full_object_name(p)
            try:
                self.client.head_object(ns, bucket, obj_name)
                results.append(True)
            except oci.exceptions.ServiceError as e:
                if e.status == 404:
                    results.append(False)
                else:
                    raise
        return results

    def info_file(self, path):
        import oci

        ns, bucket, obj_name = self._full_object_name(path)
        try:
            resp = self.client.head_object(ns, bucket, obj_name)
            metadata = resp.headers.get("opc-meta-metaflow-user-attributes")
            return True, json.loads(metadata) if metadata else None
        except oci.exceptions.ServiceError as e:
            if e.status == 404:
                return False, None
            raise

    def size_file(self, path):
        import oci

        ns, bucket, obj_name = self._full_object_name(path)
        try:
            resp = self.client.head_object(ns, bucket, obj_name)
            return int(resp.headers.get("content-length", 0))
        except oci.exceptions.ServiceError as e:
            if e.status == 404:
                return None
            raise

    def list_content(self, paths):
        ns, bucket, prefix_root = self._parsed_root()
        strip_len = len(self.datastore_root.rstrip("/")) + 1
        results = []
        for p in paths:
            p = p.rstrip("/") + "/"
            full_prefix = "/".join([prefix_root, p]) if prefix_root else p
            next_start = None
            while True:
                resp = self.client.list_objects(
                    ns,
                    bucket,
                    prefix=full_prefix,
                    delimiter="/",
                    start=next_start,
                )
                listing = resp.data
                for obj in listing.objects:
                    rel = obj.name
                    if prefix_root:
                        rel = rel[len(prefix_root) + 1 :]
                    results.append(self.list_content_result(path=rel, is_file=True))
                for pfx in listing.prefixes or []:
                    rel = pfx.rstrip("/")
                    if prefix_root:
                        rel = rel[len(prefix_root) + 1 :]
                    results.append(
                        self.list_content_result(path=rel.rstrip("/"), is_file=False)
                    )
                next_start = listing.next_start_with
                if not next_start:
                    break
        return results

    def save_bytes(self, path_and_bytes_iter, overwrite=False, len_hint=0):
        import oci

        ns, bucket, _ = self._parsed_root()
        for path, obj in path_and_bytes_iter:
            _, _, obj_name = self._full_object_name(path)
            metadata = None
            if isinstance(obj, tuple):
                obj, metadata = obj

            if not overwrite:
                try:
                    self.client.head_object(ns, bucket, obj_name)
                    continue  # already exists
                except oci.exceptions.ServiceError as e:
                    if e.status != 404:
                        raise

            kwargs = {}
            if metadata is not None:
                kwargs["opc_meta"] = {
                    "metaflow-user-attributes": json.dumps(metadata)
                }

            with obj as data:
                body = data.read()
            self.client.put_object(ns, bucket, obj_name, body, **kwargs)

    def load_bytes(self, keys):
        tmpdir = mkdtemp(dir=ARTIFACT_LOCALROOT, prefix="metaflow.oci.load_bytes.")
        import oci

        try:
            items = []
            ns, bucket, _ = self._parsed_root()
            for key in keys:
                _, _, obj_name = self._full_object_name(key)
                tmp_filename = os.path.join(tmpdir, str(uuid.uuid4()))
                try:
                    resp = self.client.get_object(ns, bucket, obj_name)
                    with open(tmp_filename, "wb") as f:
                        for chunk in resp.data.raw.stream(1024 * 1024):
                            f.write(chunk)
                    meta_hdr = resp.headers.get(
                        "opc-meta-metaflow-user-attributes"
                    )
                    metadata = json.loads(meta_hdr) if meta_hdr else None
                    items.append((key, tmp_filename, metadata))
                except oci.exceptions.ServiceError as e:
                    if e.status == 404:
                        items.append((key, None, None))
                    else:
                        raise
        except Exception:
            if os.path.exists(tmpdir):
                shutil.rmtree(tmpdir)
            raise

        class _Closer(object):
            @staticmethod
            def close():
                if os.path.isdir(tmpdir):
                    shutil.rmtree(tmpdir)

        return CloseAfterUse(iter(items), closer=_Closer)
