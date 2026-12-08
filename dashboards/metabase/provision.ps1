function Invoke-Metabase([string]$Method, [string]$Path, $Body) {
    $options = @{
        Uri = "$metabaseUrl$Path"
        Method = $Method
        UseBasicParsing = $true
        TimeoutSec = 45
    }
    if ($metabaseHeaders) { $options.Headers = $metabaseHeaders }
    if ($null -ne $Body) {
        $options.ContentType = 'application/json'
        $options.Body = ConvertTo-Json -InputObject $Body -Depth 15 -Compress
    }
    try { Invoke-RestMethod @options } catch {
        $code = if ($_.Exception.Response) { [int]$_.Exception.Response.StatusCode } else { 'unreachable' }
        $validation = ''
        if ($code -eq 400 -and $Method -eq 'Put' -and $Path -match '^/api/dashboard/\d+$' -and $_.ErrorDetails.Message) {
            $message = $_.ErrorDetails.Message
            try {
                $response = ConvertFrom-Json -InputObject $message
                if ($response.errors) {
                    $validation = ' Invalid fields: ' + ($response.errors.PSObject.Properties.Name -join ', ') + '.'
                }
            } catch {
                # Some versions return a plain-text response.
            }
        }
        $failure = [InvalidOperationException]::new("Metabase $Method $Path failed ($code).$validation")
        $failure.Data['MetabaseStatusCode'] = $code
        throw $failure
    }
}

function Initialize-Metabase([string]$AdminPassword, [string]$WarehousePassword) {
    $ready = $false
    $deadline = [datetime]::UtcNow.AddMinutes(4)
    do {
        try { $ready = (Invoke-RestMethod "$metabaseUrl/api/health" -UseBasicParsing -TimeoutSec 5).status -eq 'ok' }
        catch { $ready = $false }
        if (-not $ready) { Start-Sleep -Seconds 3 }
    } until ($ready -or [datetime]::UtcNow -ge $deadline)
    if (-not $ready) { throw 'Metabase did not become healthy on port 7730.' }

    $email = 'admin@olist.local'
    $metadata = Invoke-Metabase 'Get' '/api/session/properties'
    $session = $null
    if ($metadata.'has-user-setup' -ne $true -and $metadata.'setup-token') {
        try {
            $session = Invoke-Metabase 'Post' '/api/setup' @{
                token = $metadata.'setup-token'
                user = @{email=$email; first_name='Olist'; last_name='Admin'; password=$AdminPassword}
                prefs = @{allow_tracking=$false; site_name='Olist Analytics'}
            }
        } catch {
            if ($_.Exception.Data['MetabaseStatusCode'] -ne 403) { throw }
            Write-Host 'Metabase refused first-time setup. Trying the existing local admin login...'
        }
    }
    if ($null -eq $session) {
        $session = Invoke-Metabase 'Post' '/api/session' @{username=$email; password=$AdminPassword}
    }
    if (-not $session.id) { throw 'Metabase did not return a session ID.' }
    $script:metabaseHeaders = @{'X-Metabase-Session'=$session.id}
    $databases = Invoke-Metabase 'Get' '/api/database'
    $database = $databases.data | Where-Object name -eq 'Olist Warehouse' | Select-Object -First 1
    if (-not $database) {
        $database = Invoke-Metabase 'Post' '/api/database' @{
            name='Olist Warehouse'; engine='postgres'
            details=@{host='postgres'; port=5432; dbname='warehouse'; user='olist_bi'; password=$WarehousePassword; ssl=$false}
        }
    }
    if (-not $database.id) { throw 'Metabase warehouse connection is missing.' }

    $dashboardName = 'Olist Marketplace Analytics'
    # Windows PowerShell can emit a REST JSON array as a single pipeline item.
    $dashboards = Invoke-Metabase 'Get' '/api/dashboard'
    $dashboard = $dashboards | Where-Object name -eq $dashboardName | Select-Object -First 1
    if (-not $dashboard) {
        $dashboard = Invoke-Metabase 'Post' '/api/dashboard' @{name=$dashboardName; description='Sales, payments, fulfillment and inventory'}
    }
    $dashboard = Invoke-Metabase 'Get' "/api/dashboard/$($dashboard.id)"
    $existingCards = Invoke-Metabase 'Get' '/api/card'
    $definitions = Get-Content -Raw -LiteralPath dashboards/metabase/cards.json | ConvertFrom-Json
    $placed = @($dashboard.dashcards | Where-Object { $null -ne $_ })
    $row = 0
    if ($placed.Count) { $row = [int](($placed | ForEach-Object { $_.row + $_.size_y }) | Measure-Object -Maximum).Maximum }
    $sizeBefore = $placed.Count
    $firstCard = $null
    foreach ($definition in $definitions) {
        $card = $existingCards | Where-Object { $_.name -eq $definition.name -and $_.database_id -eq $database.id } | Select-Object -First 1
        if (-not $card) {
            $card = Invoke-Metabase 'Post' '/api/card' @{
                name=$definition.name; type='question'; display=$definition.display; visualization_settings=@{}
                dataset_query=@{database=$database.id; type='native'; native=@{query=$definition.sql}}
            }
        }
        $cardId = 0
        if (-not [int]::TryParse([string]$card.id, [ref]$cardId) -or $cardId -le 0) {
            throw "Metabase returned an invalid card ID for '$($definition.name)'."
        }
        if (-not $firstCard) { $firstCard = $cardId }
        if ($cardId -notin $placed.card_id) {
            $placement = @{
                id=-($placed.Count+1); card_id=$cardId; row=$row; col=0; size_x=24; size_y=6
            }
            if ($dashboard.tabs.Count -gt 0) { $placement.dashboard_tab_id = [int]$dashboard.tabs[0].id }
            $placed += $placement
            $row += 6
        }
    }
    if ($placed.Count -gt $sizeBefore) {
        Invoke-Metabase 'Put' "/api/dashboard/$($dashboard.id)" @{dashcards=$placed} | Out-Null
    }
    $dashboard = Invoke-Metabase 'Get' "/api/dashboard/$($dashboard.id)"
    if ($firstCard -notin $dashboard.dashcards.card_id) { throw 'Reconciliation question is absent from the dashboard.' }
    return [pscustomobject]@{dashboard_id=$dashboard.id; card_id=$firstCard}
}
