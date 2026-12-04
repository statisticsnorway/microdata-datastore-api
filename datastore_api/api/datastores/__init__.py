from fastapi import APIRouter, Depends

from datastore_api.adapter import db
from datastore_api.adapter.auth.dependencies import (
    authorize_api_key,
    authorize_data_administrator,
    authorize_datastore_provisioner,
)
from datastore_api.adapter.db.models import Datastore, UserInfo
from datastore_api.api import observability
from datastore_api.api.common.dependencies import get_datastore_id
from datastore_api.api.datastores import (
    data,
    importable_datasets,
    jobs,
    languages,
    metadata,
    public_key,
    targets,
)
from datastore_api.api.datastores.models import (
    NewDatastoreRequest,
    UpdateBumpEnabledRequest,
)
from datastore_api.api.jobs.models import NewJobResponse
from datastore_api.domain.datastores import (
    create_new_datastore,
)

router = APIRouter()


@router.get("", dependencies=[Depends(authorize_datastore_provisioner)])
async def get_datastores(
    db_client: db.DatabaseClient = Depends(db.get_database_client),
) -> list[Datastore]:
    return db_client.get_datastores()


@router.post("")
async def new_datastore(
    validated_body: NewDatastoreRequest,
    db_client: db.DatabaseClient = Depends(db.get_database_client),
    user_info: UserInfo = Depends(authorize_datastore_provisioner),
) -> NewJobResponse:
    new_datastore = validated_body.generate_new_datastore_from_request()
    return create_new_datastore(new_datastore, db_client, user_info)


@router.get("/rdns")
async def get_datastores_rdns(
    db_client: db.DatabaseClient = Depends(db.get_database_client),
) -> list[str]:
    datastores = db_client.get_datastores()
    return [datastore.rdn for datastore in datastores]


@router.get(
    "/{datastore_rdn}", dependencies=[Depends(authorize_datastore_provisioner)]
)
async def get_datastore(
    db_client: db.DatabaseClient = Depends(db.get_database_client),
    datastore_id: int = Depends(get_datastore_id),
) -> Datastore:
    return db_client.get_datastore(datastore_id)


@router.delete(
    "/{datastore_rdn}", dependencies=[Depends(authorize_datastore_provisioner)]
)
async def delete_datastore(
    datastore_id: int = Depends(get_datastore_id),
    db_client: db.DatabaseClient = Depends(db.get_database_client),
) -> None:
    db_client.delete_datastore(datastore_id)


@router.get(
    "/{datastore_rdn}/directory", dependencies=[Depends(authorize_api_key)]
)
async def get_datastore_directory(
    db_client: db.DatabaseClient = Depends(db.get_database_client),
    datastore_id: int = Depends(get_datastore_id),
) -> str:
    return db_client.get_datastore(datastore_id).directory


@router.get(
    "/{datastore_rdn}/bump-enabled",
    dependencies=[Depends(authorize_data_administrator)],
)
async def get_bump_enabled(
    db_client: db.DatabaseClient = Depends(db.get_database_client),
    datastore_id: int = Depends(get_datastore_id),
) -> bool:
    return db_client.get_datastore(datastore_id).bump_enabled


@router.put(
    "/{datastore_rdn}/bump-enabled",
    dependencies=[Depends(authorize_datastore_provisioner)],
)
async def update_bump_enabled(
    request: UpdateBumpEnabledRequest,
    db_client: db.DatabaseClient = Depends(db.get_database_client),
    datastore_id: int = Depends(get_datastore_id),
) -> None:
    db_client.update_bump_enabled(datastore_id, request.bump_enabled)


router.include_router(jobs.router, prefix="/{datastore_rdn}/jobs")
router.include_router(metadata.router, prefix="/{datastore_rdn}/metadata")
router.include_router(data.router, prefix="/{datastore_rdn}/data")
router.include_router(
    importable_datasets.router, prefix="/{datastore_rdn}/importable-datasets"
)
router.include_router(targets.router, prefix="/{datastore_rdn}/targets")
router.include_router(languages.router, prefix="/{datastore_rdn}/languages")
router.include_router(public_key.router, prefix="/{datastore_rdn}/public-key")

router.include_router(observability.router, prefix="/{datastore_rdn}/health")
