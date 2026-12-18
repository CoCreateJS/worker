module.exports = {
    "organizationId": "",
    "key": "",
    "host": "",
    "sources": [
        {
            "array": "files",
            "object": {
                "name": "index.html",
                "path": "/docs/worker",
                "pathname": "/docs/worker/index.html",
                "src": "{{./docs/index.html}}",
                "host": [
                    "*"
                ],
                "directory": "worker",
                "content-type": "text/html",
                "public": "true"
            }
        }
    ]
};
