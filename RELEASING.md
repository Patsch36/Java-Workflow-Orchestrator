# Releasing MiniFlow to Maven Central

## Prerequisites

1. **Sonatype account** — Register at [central.sonatype.com](https://central.sonatype.com)  
   Submit a namespace claim for `io.github.patsch36` (GitHub verification is automatic).

2. **GPG key** — Generate and publish your signing key:
   ```bash
   gpg --gen-key
   gpg --keyserver keyserver.ubuntu.com --send-keys <KEY_ID>
   ```

3. **`~/.m2/settings.xml`** — Add your Sonatype credentials:
   ```xml
   <settings>
     <servers>
       <server>
         <id>ossrh</id>
         <username>YOUR_SONATYPE_USERNAME</username>
         <password>YOUR_SONATYPE_PASSWORD</password>
       </server>
     </servers>
   </settings>
   ```

## Release steps

```bash
# 1. Update CHANGELOG.md — move Unreleased → [x.y.z] with today's date
# 2. Set release version
mvn versions:set -DnewVersion=0.1.0 -DgenerateBackupPoms=false

# 3. Full verify (tests + coverage + javadoc)
mvn verify

# 4. Deploy to Maven Central (activates the release profile: sources, javadoc, GPG sign)
mvn deploy -P release

# 5. Tag and push
git add pom.xml CHANGELOG.md
git commit -m "chore: release v0.1.0"
git tag v0.1.0
git push origin main --tags

# 6. Bump to next snapshot
mvn versions:set -DnewVersion=0.2.0-SNAPSHOT -DgenerateBackupPoms=false
git add pom.xml
git commit -m "chore: prepare next development iteration"
git push origin main
```

## Verifying the release

After deployment, the artifact should appear at:  
`https://central.sonatype.com/artifact/io.github.patsch36/miniflow`

Maven propagation to search.maven.org typically takes ~10–30 minutes.
