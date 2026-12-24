PS minigo> go run ./cmd/coordinator


PS minigo> go run ./cmd/storage-node `
    -id node-1 `
    -listen :19001 `
    -address http://localhost:19001 `
    -data .\data-node-1 `
    -coordinator http://localhost:19000



reserve request

PS minigo> $body = @{
>>     object_key     = "integration-test/reservation.bin"
>>     required_bytes = 1048576
>>     replicas       = 1
>> } | ConvertTo-Json
>>
>> $reservation = Invoke-RestMethod `
>>     -Uri http://localhost:19000/reservations `
>>     -Method Post `
>>     -ContentType "application/json" `
>>     -Body $body
>>
>> $reservation | ConvertTo-Json -Depth 10

response answer

{
    "reservation":  {
                        "id":  "f05c75e04be8eec1c9e991cd6ec269f0",
                        "object_key":  "integration-test/reservation.bin",
                        "required_bytes":  1048576,
                        "replicas":  1,
                        "node_ids":  [
                                         "node-1"
                                     ],
                        "status":  "pending",
                        "created_at":  "2026-12-01T23:25:52.5240957Z",
                        "expires_at":  "2026-12-01T23:27:52.5240957Z"
                    },
    "nodes":  [
                  {
                      "id":  "node-1",
                      "address":  "http://localhost:19001",
                      "free_bytes":  13769936896
                  }
              ]
}


get all nodes

minigo> Invoke-RestMethod http://localhost:19000/nodes |
>>     ConvertTo-Json -Depth 10

response answer

{
    "count":  1,
    "nodes":  [
                  {
                      "id":  "node-1",
                      "address":  "http://localhost:19001",
                      "data_dir":  "C:\\xampp\\htdocs\\minigo\\data-node-1",
                      "total_bytes":  127423688704,
                      "free_bytes":  13769805824,
                      "reserved_bytes":  1048576,
                      "committed_bytes":  0,
                      "capacity_observed_at":  "2026-12-01T23:25:55.1150754Z",
                      "status":  "online",
                      "last_heartbeat":  "2026-12-01T23:25:55.1389388Z"
                  }
              ]
}


delete reserve request

minigo> $reservationId = if ($reservation.reservation.id) {
>>     $reservation.reservation.id
>> } else {
>>     $reservation.id
>> }
>>
>> Invoke-RestMethod `
>>     -Uri "http://localhost:19000/reservations/$reservationId" `
>>     -Method Delete

response type: err|nil


check nodes

minigo> Invoke-RestMethod http://localhost:19000/nodes | ConvertTo-Json -Depth 10

response answer

{
    "count":  1,
    "nodes":  [
                  {
                      "id":  "node-1",
                      "address":  "http://localhost:19001",
                      "data_dir":  "C:\\xampp\\htdocs\\minigo\\data-node-1",
                      "total_bytes":  127423688704,
                      "free_bytes":  13769453568,
                      "reserved_bytes":  0,
                      "committed_bytes":  0,
                      "capacity_observed_at":  "2026-12-01T23:26:15.1161652Z",
                      "status":  "online",
                      "last_heartbeat":  "2026-12-01T23:26:15.1262567Z"
                  }
              ]
}

upload test

.\scripts\upload.ps1 `
    -File ".\sample-upload.txt" `
    -Key "integration-test/download-test.txt"


download test

minigo> .\scripts\download.ps1 `
    -Key "integration-test/download-test.txt" `
    -Output ".\downloads\download-test.txt"


Get-Content .\downloads\download-test.txt