# NYC DSA Healthcare Website

A Pelican-powered static site for the NYC DSA Healthcare Working Group, deployed automatically to GitHub Pages.

## Local Development

### Prerequisites

- Python 3.12+
- [Pipenv](https://pipenv.pypa.io/en/latest/)

Install pipenv if you haven't:
```bash
pip install pipenv
```

### Setup

1. Clone the repository:
```bash
git clone https://github.com/nyc-dsa-healthcare/nyc-dsa-healthcare.github.io.git
cd nyc-dsa-healthcare.github.io
```

2. Install dependencies with Pipenv:
```bash
make install
# Or directly: pipenv install
```

This creates a virtual environment and installs Pelican with Markdown support.

### Running the development server

```bash
make devserver
```

Then visit http://localhost:8000 to see your site.

To stop the server, press `Ctrl+C`.

### Running Pelican commands

Use `pipenv run` to execute Pelican commands:

```bash
# Build the site
pipenv run pelican content -o output -s pelicanconf.py

# List all available commands
pipenv run pelican --help
```

Or use the Makefile shortcuts:

```bash
make html        # Build once
make clean       # Remove output/
make regenerate  # Auto-regenerate on changes
make serve       # Serve only (no regeneration)
```

### Using the virtual environment directly

```bash
# Enter the virtual environment
pipenv shell

# Now you can run pelican directly
pelican content -o output -s pelicanconf.py
pelican -lr content -o output -s pelicanconf.py  # dev server

# Exit the virtual environment
exit
```

## Adding Content

Create new content in the `content/` directory:

- **Pages**: Add to `content/pages/` for static pages
- **Blog posts**: Add to `content/` directly or organize by category

Example:
```markdown
Title: My Post Title
Date: 2024-02-24
Category: General
Tags: tag1, tag2
Slug: my-post
Author: Your Name

Your content here...
```

## Deployment

The site is automatically deployed to GitHub Pages via GitHub Actions when you push to the `main` branch. No manual steps needed!

### GitHub Pages Settings

Ensure your repository is configured:
1. Go to **Settings → Pages**
2. Set **Source** to "GitHub Actions"
3. (Optional) Enable **Enforce HTTPS**

## Managing Dependencies

### Add new packages

```bash
pipenv install <package>
```

For development dependencies:
```bash
pipenv install --dev <package>
```

### Update dependencies

```bash
pipenv update
```

### Generate lock file

```bash
pipenv lock
```

## Project Structure

```
.
├── .github/workflows/pelican.yml  # GitHub Actions workflow
├── content/                       # Website content (Markdown files)
├── output/                        # Generated site (not in git)
├── pelicanconf.py                 # Development settings
├── publishconf.py                 # Production settings
├── Pipfile                        # Pipenv dependencies
├── Pipfile.lock                   # Locked dependency versions
└── Makefile                       # Convenience commands
```

### Why both Pipfile and requirements.txt?

- **Pipfile/Pipfile.lock**: Used for local development with Pipenv
- **requirements.txt**: Generated for GitHub Actions compatibility

The `Pipfile` is the source of truth. You can regenerate `requirements.txt` if needed:
```bash
pipenv requirements > requirements.txt
```

## Theme

By default, Pelican uses a simple theme. To use a custom theme, add to `pelicanconf.py`:

```python
THEME = "path/to/theme"
```

Or specify a GitHub repo in the GitHub Actions Workflow (see `.github/workflows/pelican.yml`).

## Donations Tracker — update history

Running log of the user-facing "tool updates" shown on the Healthcare Donations
Tracker page. The on-page changelog only shows the most recent entry; older
entries are retired from the page and kept here for the record.

### Saturday, December 12, 2026
- **Lobbying data added (major change).** Now track how much healthcare
  organizations spend lobbying New York State government, drawn from the
  semi-annual reports filed with the NYS Commission on Ethics and
  Lobbying in Government. Filings don't show exactly who was lobbied, but reveal
  the sheer amount of capital healthcare organizations pour into Albany to get
  policy decisions made in their favor.
- **Data refreshed through December 2026.** Donation figures current as of early
  December 2026. November looks lighter than other months because of a reporting
  lag combined with the drop in spending that typically follows an election.
- **Lobbying reporting lag.** July–December 2026 lobbying activity is not
  reported until mid-January 2027, so it is not yet reflected.

### Sunday, September 27, 2026
- **Party committees added (major change).** Began tracking healthcare-industry
  money to the Democratic and Republican state, county, Senate, and Assembly
  campaign committees. Because state law lets these committees accept nearly
  unlimited contributions, corporations and industry PACs funnel most of their
  political money through them rather than giving to individual candidates, who
  face strict limits. Capturing that flow made the overall total jump sharply
  (~$9 million to ~$31 million).
- **Unions are now separate.** Union donations shown as their own set of
  contributors with their own total, not counted in the healthcare-industry
  figure. Unions tracked: SEIU, CWA, NYSNA, DC37, UFT, and Doctors Council.
- **Healthcare share added.** Each recipient now shows what percentage of all
  the money they raised comes from the healthcare industry.

## License

[Your license here]
