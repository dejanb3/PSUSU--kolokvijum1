# PSUSU--kolokvijum1

## Pokretanje testova i code coverage

Brisanje starih i dodavanje novih test coverage-a:

dotnet test --collect:"XPlat Code Coverage"
reportgenerator -reports:"**/coverage.cobertura.xml" -targetdir:"coveragereport" -reporttypes:Html
