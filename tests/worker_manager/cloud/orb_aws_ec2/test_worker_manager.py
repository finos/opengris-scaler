import unittest

from scaler.worker_manager.cloud.orb_aws_ec2.worker_manager import ORBAWSEC2WorkerManager, _extract_git_url_and_branch


class TestORBAWSEC2WorkerManagerValidateRequirements(unittest.TestCase):
    def test_raises_when_opengris_scaler_missing(self) -> None:
        requirements = "boto3\nrequests>=2.0\n"
        with self.assertRaises(ValueError):
            ORBAWSEC2WorkerManager._validate_requirements(requirements)

    def test_passes_when_opengris_scaler_present(self) -> None:
        requirements = "boto3\nopengris-scaler>=1.0\n"
        ORBAWSEC2WorkerManager._validate_requirements(requirements)

    def test_passes_with_underscore_variant(self) -> None:
        requirements = "opengris_scaler\n"
        ORBAWSEC2WorkerManager._validate_requirements(requirements)

    def test_passes_with_extras(self) -> None:
        requirements = "opengris-scaler[orb]\n"
        ORBAWSEC2WorkerManager._validate_requirements(requirements)

    def test_ignores_comments_and_flags(self) -> None:
        requirements = "# opengris-scaler\n-r base.txt\nboto3\n"
        with self.assertRaises(ValueError):
            ORBAWSEC2WorkerManager._validate_requirements(requirements)

    def test_passes_with_direct_url(self) -> None:
        requirements = "opengris-scaler\nhttps://example.com/mypackage.whl\n"
        ORBAWSEC2WorkerManager._validate_requirements(requirements)

    def test_raises_on_malformed_line(self) -> None:
        requirements = "opengris-scaler\n!!!invalid package!!!\n"
        with self.assertRaises(ValueError, msg="Invalid requirement line"):
            ORBAWSEC2WorkerManager._validate_requirements(requirements)

    def test_raises_on_local_path(self) -> None:
        requirements = "opengris-scaler\n./local_package\n"
        with self.assertRaises(ValueError, msg="Invalid requirement line"):
            ORBAWSEC2WorkerManager._validate_requirements(requirements)


class TestExtractGitURLAndBranch(unittest.TestCase):
    def test_https_with_branch(self) -> None:
        reqs = "opengris-scaler @ git+https://github.com/org/repo.git@main\n"
        self.assertEqual(_extract_git_url_and_branch(reqs), ("https://github.com/org/repo.git", "main"))

    def test_https_without_branch(self) -> None:
        reqs = "opengris-scaler @ git+https://github.com/org/repo.git\n"
        self.assertEqual(_extract_git_url_and_branch(reqs), ("https://github.com/org/repo.git", ""))

    def test_ssh_with_user_at_host_and_branch(self) -> None:
        reqs = "opengris-scaler @ git+ssh://git@github.com/org/repo.git@main\n"
        self.assertEqual(_extract_git_url_and_branch(reqs), ("ssh://git@github.com/org/repo.git", "main"))

    def test_https_with_token_auth(self) -> None:
        reqs = "opengris-scaler @ git+https://TOKEN@github.com/org/repo.git@main\n"
        self.assertEqual(_extract_git_url_and_branch(reqs), ("https://TOKEN@github.com/org/repo.git", "main"))

    def test_env_marker_stripped(self) -> None:
        reqs = 'opengris-scaler @ git+https://github.com/org/repo.git@main; python_version<"3.9"\n'
        self.assertEqual(_extract_git_url_and_branch(reqs), ("https://github.com/org/repo.git", "main"))

    def test_comment_line_ignored(self) -> None:
        reqs = "# opengris-scaler @ git+https://github.com/org/repo.git@main\nopengris-scaler\n"
        self.assertIsNone(_extract_git_url_and_branch(reqs))

    def test_no_git_url_returns_none(self) -> None:
        reqs = "opengris-scaler>=1.0\nboto3\n"
        self.assertIsNone(_extract_git_url_and_branch(reqs))

    def test_scaler_git_url_returned_after_other_git_url(self) -> None:
        reqs = (
            "other @ git+https://github.com/org/other.git@dev\n"
            "opengris-scaler @ git+https://github.com/org/repo.git@main\n"
        )
        self.assertEqual(_extract_git_url_and_branch(reqs), ("https://github.com/org/repo.git", "main"))

    def test_normalized_scaler_name_with_extras(self) -> None:
        reqs = "OpenGRIS_Scaler[all] @ git+https://github.com/org/repo.git@main\n"
        self.assertEqual(_extract_git_url_and_branch(reqs), ("https://github.com/org/repo.git", "main"))

    def test_other_git_url_only_returns_none(self) -> None:
        reqs = "other @ git+https://github.com/org/other.git@dev\nopengris-scaler>=1.0\n"
        self.assertIsNone(_extract_git_url_and_branch(reqs))
