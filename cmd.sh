SCHEMA_REGISTRY_URL="https://rc1a-4ikju28p83gcc0u6.mdb.yandexcloud.net:443"
USERNAME="<some-sername>"
PASSWORD="<some-password>"
INPUT_SCHEMA_NAME=input-value
OUTPUT_SCHEMA_NAME=output-value

echo "Registering input schema..."
curl -X POST \
    --cacert /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
    -u "$USERNAME:$PASSWORD" \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    -d "{\"schemaType\":\"JSON\",\"schema\":$(jq -Rs . schema.json)}" \
    $SCHEMA_REGISTRY_URL/subjects/$INPUT_SCHEMA_NAME/versions
echo "\n"

echo "Registering output schema..."
curl -X POST \
    --cacert /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
    -u "$USERNAME:$PASSWORD" \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    -d "{\"schemaType\":\"JSON\",\"schema\":$(jq -Rs . schema.json)}" \
    $SCHEMA_REGISTRY_URL/subjects/$OUTPUT_SCHEMA_NAME/versions
echo "\n"

echo "Getting input schema versions..."
curl -X GET \
    --cacert /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
    -u "$USERNAME:$PASSWORD" \
    $SCHEMA_REGISTRY_URL/subjects/$INPUT_SCHEMA_NAME/versions
echo "\n"

echo "Getting output schema versions..."
curl -X GET \
    --cacert /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
    -u "$USERNAME:$PASSWORD" \
    $SCHEMA_REGISTRY_URL/subjects/$OUTPUT_SCHEMA_NAME/versions
echo "\n"

echo "Getting schema subjects..."
curl -X GET \
    --cacert /usr/local/share/ca-certificates/Yandex/YandexInternalRootCA.crt \
    -u "$USERNAME:$PASSWORD" \
    $SCHEMA_REGISTRY_URL/subjects
echo "\n"