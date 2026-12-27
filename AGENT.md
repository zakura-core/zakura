# Frozen transaction vectors

Before changing, removing or regenerating a frozen transaction, spent coin, proof, signature, digest, balance or expected verdict, show the user a prominent **WARNING: Frozen consensus vector change** in chat and repeat it in the PR description.

Name each affected case and network upgrade, show the old and proposed results (use lengths and hashes for binary data), and explain the compatibility impact for existing transactions and wallets. Identify the independent implementation, released version or specification used to verify the new result. State explicitly when that evidence is missing.

Never refresh expected values just to make a failing test pass. Investigate the first difference, preserve the old case for historical replay, and check the corresponding vectors in both Zakura and Common. When adding cases, report whether any existing expectation changed.
