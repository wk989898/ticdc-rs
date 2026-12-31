// Read through a separate Azure SDK client so the sink cannot supply its own evidence.
const { BlobServiceClient } = require("@azure/storage-blob");

async function main() {
    const service = BlobServiceClient.fromConnectionString(process.env.AZURITE_FIXTURE);
    const container = service.getContainerClient("handoff");
    if (process.argv[2] === "create") {
        await container.create();
        return;
    }
    const files = {};
    for await (const { name } of container.listBlobsFlat()) {
        const content = await container.getBlobClient(name).downloadToBuffer();
        files[name] = content.toString("base64");
    }
    process.stdout.write(JSON.stringify(files));
}

main().catch(error => { console.error(error); process.exitCode = 1; });
