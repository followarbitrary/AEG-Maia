# Invoked by tls.rs with a private test directory and an ephemeral UDP port.
# Trust only this run's self-signed certificate and forbid TCP fallback.
$url = "https://127.0.0.1:$env:MAIA_TEST_UDP_PORT/health"
$ErrorActionPreference = 'Stop'
if (-not [System.Net.Quic.QuicConnection]::IsSupported) { throw 'MsQuic is unavailable' }
$cert = [System.Security.Cryptography.X509Certificates.X509Certificate2]::CreateFromPem((Get-Content -Raw -LiteralPath 'cert.pem'))
$handler = [System.Net.Http.SocketsHttpHandler]::new()
$handler.UseProxy = $false
$handler.AllowAutoRedirect = $false
$trust = [System.Security.Cryptography.X509Certificates.X509ChainPolicy]::new()
$trust.TrustMode = 'CustomRootTrust'
$trust.RevocationMode = 'NoCheck'
$null = $trust.CustomTrustStore.Add($cert)
$handler.SslOptions.CertificateChainPolicy = $trust
$client = [System.Net.Http.HttpClient]::new($handler)
$client.Timeout = [TimeSpan]::FromSeconds(7)
$request = [System.Net.Http.HttpRequestMessage]::new([System.Net.Http.HttpMethod]::Get, $url)
$request.Version = [Version]'3.0'
$request.VersionPolicy = 'RequestVersionExact'
$response = $client.SendAsync($request).GetAwaiter().GetResult()
$null = $response.EnsureSuccessStatusCode()
if ($response.Version.Major -ne 3) { throw 'Expected HTTP/3' }
$response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
$client.Dispose()
$cert.Dispose()
